//! What the catalog stores about subscriptions to other databases.

use std::collections::BTreeSet;

use crate::error::{Error, Result};
use crate::page::meta::{check_ascending, read_bounded_count};
use crate::types::{
    DatabaseId, SubscriptionId, TableId, ViewId, decode_str, encode_str, read_u8, read_u32,
    read_u64,
};

/// A table or materialized view of a source database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RelationId {
    Table(TableId),
    View(ViewId),
}

impl RelationId {
    /// Bytes [`Self::encode`] writes.
    pub(crate) const ENCODED_LEN: usize = 1 + 4;

    pub(crate) fn encode(self, out: &mut Vec<u8>) {
        let (tag, id) = match self {
            Self::Table(id) => (0, id.0),
            Self::View(id) => (1, id.0),
        };
        out.push(tag);
        out.extend_from_slice(&id.to_le_bytes());
    }

    pub(crate) fn decode(input: &mut &[u8]) -> Result<Self> {
        let tag = read_u8(input)?;
        let id = read_u32(input)?;
        match tag {
            _ if id == 0 => Err(invalid("relation ID 0")),
            0 => Ok(Self::Table(TableId(id))),
            1 => Ok(Self::View(ViewId(id))),
            _ => Err(invalid(&format!("relation tag {tag}"))),
        }
    }
}

/// The relations of the source that a subscription copies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplicationScope {
    /// All current and future tables.
    AllTables,
    /// Tables by name, each with an optional row predicate.
    Tables(Vec<(String, Option<String>)>),
    /// The output of one materialized view, copied into a table. `key` names output columns that
    /// identify a row and become the primary key of the copy. It may be empty.
    View {
        name: String,
        predicate: Option<String>,
        key: Vec<String>,
    },
}

/// How far a subscription is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum SubscriptionState {
    /// The initial copy is not complete. After a restart it starts again.
    Bootstrapping = 0,
    Active = 1,
    /// Its tables are being dropped one by one. Only dropping it again finishes that.
    Dropping = 2,
}

/// One relation of the source and the local table with its copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelationMapping {
    pub source: RelationId,
    /// The schema version of the source that the copy has. `1` for a view.
    pub source_version: u32,
    pub local_table: TableId,
}

/// Persistent catalog entry for one subscription.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscriptionEntry {
    pub id: SubscriptionId,
    pub name: String,
    pub scope: ReplicationScope,
    /// Put before the name of every copied table.
    pub name_prefix: String,
    pub source_id: DatabaseId,
    /// The databases that the source follows itself, directly or through others. Ascending.
    pub upstream_ids: Vec<DatabaseId>,
    /// The CDC slot on the source.
    pub slot_name: String,
    /// `0` until the initial copy is complete. Nobody can read the tables until then.
    pub slot_generation: u64,
    pub state: SubscriptionState,
    /// The source commit of the last DDL applied here, or the cut of the initial copy.
    pub ddl_applied_ts: u64,
    /// Ascending by source relation.
    pub relations: Vec<RelationMapping>,
}

/// Smallest encoded size of a [`SubscriptionEntry`]: `id` (u32), three empty strings, the scope
/// tag, `source_id`, the count of `upstream_ids` (u32), `slot_generation` (u64), the state (u8),
/// `ddl_applied_ts` (u64) and the count of `relations` (u32).
pub(crate) const MIN_ENCODED_SUBSCRIPTION_LEN: usize = 4 + 3 * 4 + 1 + 16 + 4 + 8 + 1 + 8 + 4;

fn invalid(what: &str) -> Error {
    Error::InvalidSchema(format!("invalid subscription: {what}"))
}

fn encode_option(value: Option<&String>, out: &mut Vec<u8>) {
    out.push(u8::from(value.is_some()));
    if let Some(value) = value {
        encode_str(value, out);
    }
}

fn decode_option(input: &mut &[u8]) -> Result<Option<String>> {
    match read_u8(input)? {
        0 => Ok(None),
        1 => decode_str(input).map(Some),
        _ => Err(invalid("option tag")),
    }
}

fn check_names<'a>(names: impl IntoIterator<Item = &'a String>, what: &str) -> Result<()> {
    let mut seen = BTreeSet::new();
    for name in names {
        if name.is_empty() || !seen.insert(name) {
            return Err(invalid(&format!("empty or repeated {what}")));
        }
    }
    Ok(())
}

impl ReplicationScope {
    /// Fail if the scope could not be read back from the catalog.
    pub(super) fn check(&self) -> Result<()> {
        let mut bytes = Vec::new();
        self.encode(&mut bytes);
        Self::decode(&mut &bytes[..]).map(|_| ())
    }

    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Self::AllTables => out.push(0),
            Self::Tables(tables) => {
                out.push(1);
                out.extend_from_slice(&(tables.len() as u32).to_le_bytes());
                for (name, predicate) in tables {
                    encode_str(name, out);
                    encode_option(predicate.as_ref(), out);
                }
            }
            Self::View {
                name,
                predicate,
                key,
            } => {
                out.push(2);
                encode_str(name, out);
                encode_option(predicate.as_ref(), out);
                out.extend_from_slice(&(key.len() as u32).to_le_bytes());
                for column in key {
                    encode_str(column, out);
                }
            }
        }
    }

    fn decode(input: &mut &[u8]) -> Result<Self> {
        match read_u8(input)? {
            0 => Ok(Self::AllTables),
            1 => {
                let count = read_bounded_count(input, 4 + 1, "subscription tables")?;
                if count == 0 {
                    return Err(invalid("no tables"));
                }
                let mut tables = Vec::with_capacity(count);
                for _ in 0..count {
                    tables.push((decode_str(input)?, decode_option(input)?));
                }
                check_names(tables.iter().map(|(name, _)| name), "table")?;
                Ok(Self::Tables(tables))
            }
            2 => {
                let name = decode_str(input)?;
                let predicate = decode_option(input)?;
                let count = read_bounded_count(input, 4, "subscription key")?;
                let mut key = Vec::with_capacity(count);
                for _ in 0..count {
                    key.push(decode_str(input)?);
                }
                check_names([&name], "view")?;
                check_names(&key, "key column")?;
                Ok(Self::View {
                    name,
                    predicate,
                    key,
                })
            }
            tag => Err(invalid(&format!("scope tag {tag}"))),
        }
    }
}

impl SubscriptionEntry {
    /// Whether the tables do not have their initial copy yet.
    pub(crate) fn is_loading(&self) -> bool {
        self.slot_generation == 0
    }

    /// Forget the relation that is copied into `local_table`, if it is one of this subscription.
    pub(crate) fn remove_table(&mut self, local_table: TableId) {
        self.relations.retain(|r| r.local_table != local_table);
    }

    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.id.0.to_le_bytes());
        encode_str(&self.name, out);
        self.scope.encode(out);
        encode_str(&self.name_prefix, out);
        out.extend_from_slice(&self.source_id.0);
        out.extend_from_slice(&(self.upstream_ids.len() as u32).to_le_bytes());
        for id in &self.upstream_ids {
            out.extend_from_slice(&id.0);
        }
        encode_str(&self.slot_name, out);
        out.extend_from_slice(&self.slot_generation.to_le_bytes());
        out.push(self.state as u8);
        out.extend_from_slice(&self.ddl_applied_ts.to_le_bytes());
        out.extend_from_slice(&(self.relations.len() as u32).to_le_bytes());
        for relation in &self.relations {
            relation.source.encode(out);
            out.extend_from_slice(&relation.source_version.to_le_bytes());
            out.extend_from_slice(&relation.local_table.0.to_le_bytes());
        }
    }

    pub(crate) fn decode(input: &mut &[u8]) -> Result<Self> {
        let id = SubscriptionId(read_u32(input)?);
        let name = decode_str(input)?;
        let scope = ReplicationScope::decode(input)?;
        let name_prefix = decode_str(input)?;
        let source_id = DatabaseId::decode(input)?;
        let count = read_bounded_count(input, 16, "subscription upstream_ids")?;
        let mut upstream_ids = Vec::with_capacity(count);
        for _ in 0..count {
            upstream_ids.push(DatabaseId::decode(input)?);
        }
        check_ascending(&upstream_ids, "subscription upstream_ids")?;
        let slot_name = decode_str(input)?;
        if name.is_empty() || slot_name.is_empty() {
            return Err(invalid("empty name"));
        }
        let slot_generation = read_u64(input)?;
        let state = match read_u8(input)? {
            0 => SubscriptionState::Bootstrapping,
            1 => SubscriptionState::Active,
            2 => SubscriptionState::Dropping,
            tag => return Err(invalid(&format!("state tag {tag}"))),
        };
        let fits = match state {
            SubscriptionState::Bootstrapping => slot_generation == 0,
            SubscriptionState::Active => slot_generation != 0,
            SubscriptionState::Dropping => true,
        };
        if !fits {
            return Err(invalid("slot generation does not match the state"));
        }
        let ddl_applied_ts = read_u64(input)?;
        const MIN_RELATION_LEN: usize = RelationId::ENCODED_LEN + 4 + 4;
        let count = read_bounded_count(input, MIN_RELATION_LEN, "subscription relations")?;
        let mut relations: Vec<RelationMapping> = Vec::with_capacity(count);
        for _ in 0..count {
            let relation = RelationMapping {
                source: RelationId::decode(input)?,
                source_version: read_u32(input)?,
                local_table: TableId(read_u32(input)?),
            };
            let of_view = matches!(relation.source, RelationId::View(_));
            if of_view != matches!(scope, ReplicationScope::View { .. })
                || relations
                    .last()
                    .is_some_and(|r| r.source >= relation.source)
            {
                return Err(invalid(
                    "relations do not match the scope or are not ascending",
                ));
            }
            relations.push(relation);
        }
        Ok(Self {
            id,
            name,
            scope,
            name_prefix,
            source_id,
            upstream_ids,
            slot_name,
            slot_generation,
            state,
            ddl_applied_ts,
            relations,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entries() -> Vec<SubscriptionEntry> {
        let scopes = [
            ReplicationScope::AllTables,
            ReplicationScope::Tables(vec![("t".into(), None), ("u".into(), Some("a > 1".into()))]),
            ReplicationScope::View {
                name: "v".into(),
                predicate: Some("n = 1".into()),
                key: vec!["n".into(), "m".into()],
            },
        ];
        let entry = |scope| {
            let source: fn(u32) -> RelationId = match scope {
                ReplicationScope::View { .. } => |id| RelationId::View(ViewId(id)),
                _ => |id| RelationId::Table(TableId(id)),
            };
            SubscriptionEntry {
                id: SubscriptionId(3),
                name: "sub".into(),
                scope,
                name_prefix: "copy_".into(),
                source_id: DatabaseId([1; 16]),
                upstream_ids: vec![DatabaseId([2; 16]), DatabaseId([3; 16])],
                slot_name: "slot".into(),
                slot_generation: 8,
                state: SubscriptionState::Active,
                ddl_applied_ts: 99,
                relations: [(4, 9), (5, 8)]
                    .map(|(id, local)| RelationMapping {
                        source: source(id),
                        source_version: 2,
                        local_table: TableId(local),
                    })
                    .to_vec(),
            }
        };
        scopes.into_iter().map(entry).collect()
    }

    fn encoded(entry: &SubscriptionEntry) -> Vec<u8> {
        let mut bytes = Vec::new();
        entry.encode(&mut bytes);
        bytes
    }

    #[test]
    fn a_stored_subscription_survives_a_round_trip_and_damage_is_an_error() {
        for entry in entries() {
            let bytes = encoded(&entry);
            assert!(bytes.len() >= MIN_ENCODED_SUBSCRIPTION_LEN);
            let mut input = &bytes[..];
            assert_eq!(SubscriptionEntry::decode(&mut input).unwrap(), entry);
            assert!(input.is_empty());
            for len in 0..bytes.len() {
                assert!(SubscriptionEntry::decode(&mut &bytes[..len]).is_err());
            }
            // Whatever still decodes is the canonical encoding of another entry.
            for at in 0..bytes.len() {
                for value in [0, 1, 2, 0x7f, 0xff] {
                    let mut changed = bytes.clone();
                    changed[at] = value;
                    let mut input = &changed[..];
                    if let Ok(entry) = SubscriptionEntry::decode(&mut input) {
                        let used = changed.len() - input.len();
                        assert_eq!(encoded(&entry), changed[..used]);
                    }
                }
            }
        }
    }

    #[test]
    fn a_copy_can_be_dropped_before_and_after_it_was_complete() {
        for generation in [0, 8] {
            let mut entry = entries().swap_remove(0);
            entry.state = SubscriptionState::Dropping;
            entry.slot_generation = generation;
            let decoded = SubscriptionEntry::decode(&mut &encoded(&entry)[..]);
            assert_eq!(decoded.unwrap(), entry);
        }
    }

    #[test]
    fn an_inconsistent_subscription_is_refused() {
        type Damage = fn(&mut SubscriptionEntry);
        let cases: [(&str, Damage); 12] = [
            ("empty name", |e| e.name.clear()),
            ("empty slot name", |e| e.slot_name.clear()),
            ("zero source ID", |e| e.source_id = DatabaseId([0; 16])),
            ("upstream order", |e| e.upstream_ids.reverse()),
            ("repeated upstream", |e| {
                e.upstream_ids[1] = e.upstream_ids[0]
            }),
            ("active without a generation", |e| e.slot_generation = 0),
            ("generation before the end of the copy", |e| {
                e.state = SubscriptionState::Bootstrapping
            }),
            ("relation order", |e| e.relations.reverse()),
            ("relation 0", |e| {
                e.relations[0].source = RelationId::Table(TableId(0))
            }),
            ("view in a scope of tables", |e| {
                e.relations[1].source = RelationId::View(ViewId(5))
            }),
            ("no tables", |e| e.scope = ReplicationScope::Tables(vec![])),
            ("repeated table", |e| {
                e.scope = ReplicationScope::Tables(vec![("t".into(), None); 2])
            }),
        ];
        for (what, damage) in cases {
            let mut entry = entries().swap_remove(0);
            damage(&mut entry);
            let result = SubscriptionEntry::decode(&mut &encoded(&entry)[..]);
            assert!(result.is_err(), "{what}");
        }
    }
}
