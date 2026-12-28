//! Durable native function catalog stored in system table [`TableId::FUNCTIONS`].
//!
//! Layout mirrors [`crate::rights::store`]: created lazily on first `CREATE FUNCTION`, holding
//! one `NextId` row (`kind = 0`) and one row per live function (`kind = 1`). Large ELF files
//! (up to 4 MiB) use the PAX overflow page chain transparently.
//!
//! # Lock order
//!
//! `FunctionStore::stored` -> DDL locks (`checkpoint_gate`, `commit_ddl_gate`,
//! `catalog_persist_lock`). Never hold `FunctionStore::stored` or any DDL lock while:
//! - invoking `UdfRuntime::validate` (disposable validator runs on the creating thread before
//!   publication and is reaped outside the DDL critical section),
//! - invoking `UdfRuntime::retire_function` or `UdfRuntime::shutdown_pool` (may wait for active
//!   leases or join background threads), or
//! - calling `RightsStore` cleanup (which takes `RightsStore::stored` before DDL locks).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};
use std::time::Duration;

use crate::db::Database;
use crate::error::{Error, InvalidFunctionReason, Result, UdfUnavailableReason};
use crate::exec::udf::{FunctionId, Signature};
use crate::sql::binder::is_builtin_function_name;
use crate::types::{ColumnDef, DataType, RowId, ScalarType, TableId, TableSchema, Value};

use super::{FunctionInfo, FunctionSpec, MAX_UDF_FILE, UdfDefinition};

/// Name of the hidden system table in the catalog. No user statement finds it.
pub const FUNCTIONS_TABLE_NAME: &str = "fdb_functions";

const KIND_NEXT_ID: i64 = 0;
const KIND_FUNCTION: i64 = 1;
const MAX_EXPORT_LEN: usize = 255;

/// Highest assignable permanent `FunctionId` (stored in `Int64`, strictly positive,
/// reserving `MAX_FUNCTION_ID + 1` as the exhausted `next_id` sentinel).
pub const MAX_FUNCTION_ID: u64 = (i64::MAX - 1) as u64;

/// Immutable lookup snapshot of all committed live function definitions.
///
/// Built during `Database::open` before rights, ordinary views, or materialized views load,
/// and replaced atomically on every `CREATE FUNCTION` / `DROP FUNCTION`. Reading metadata from
/// this snapshot never starts UDF workers, threads, mappings, or discovery (NU-28).
#[derive(Clone, Default)]
pub struct FunctionCatalogSnapshot {
    pub version: u64,
    by_name: HashMap<String, Arc<UdfDefinition>>,
    by_id: HashMap<FunctionId, Arc<UdfDefinition>>,
    ordered: Vec<Arc<UdfDefinition>>,
}

impl FunctionCatalogSnapshot {
    fn from_defs(defs: Vec<Arc<UdfDefinition>>, version: u64) -> Self {
        let mut by_name = HashMap::with_capacity(defs.len());
        let mut by_id = HashMap::with_capacity(defs.len());
        let mut ordered = defs;
        ordered.sort_by(|a, b| a.name.cmp(&b.name));
        for def in &ordered {
            by_name.insert(def.name.to_string(), Arc::clone(def));
            by_id.insert(def.id, Arc::clone(def));
        }
        Self {
            version,
            by_name,
            by_id,
            ordered,
        }
    }

    pub fn get_by_name(&self, name: &str) -> Option<&Arc<UdfDefinition>> {
        self.by_name.get(name)
    }

    pub fn get_by_id(&self, id: FunctionId) -> Option<&Arc<UdfDefinition>> {
        self.by_id.get(&id)
    }

    pub fn list(&self) -> &[Arc<UdfDefinition>] {
        &self.ordered
    }

    /// Count of live definitions, excluding the durable `NextId` row (NU-28).
    pub fn len(&self) -> usize {
        self.by_id.len()
    }

    pub fn is_empty(&self) -> bool {
        self.by_id.is_empty()
    }
}

/// Durable function catalog coordinator owned by [`Database`].
pub(crate) struct FunctionStore {
    current: RwLock<Arc<FunctionCatalogSnapshot>>,
    stored: Mutex<StoredFunctions>,
    /// Function IDs currently being dropped; concurrent view creation must refuse them.
    dropping: Mutex<Vec<FunctionId>>,
}

impl Default for FunctionStore {
    fn default() -> Self {
        Self {
            current: RwLock::new(Arc::new(FunctionCatalogSnapshot::default())),
            stored: Mutex::new(StoredFunctions {
                next_id: 1,
                next_id_row: None,
                rows_by_id: HashMap::new(),
                mutation_seq: 0,
                unknown: None,
            }),
            dropping: Mutex::new(Vec::new()),
        }
    }
}

struct StoredFunctions {
    next_id: u64,
    next_id_row: Option<RowId>,
    rows_by_id: HashMap<FunctionId, RowId>,
    mutation_seq: u64,
    unknown: Option<String>,
}

impl StoredFunctions {
    fn check_known(&self) -> Result<()> {
        match &self.unknown {
            None => Ok(()),
            Some(reason) => Err(Error::InvalidSchema(format!(
                "function catalog unavailable: {reason}"
            ))),
        }
    }
}

fn lock(stored: &Mutex<StoredFunctions>) -> MutexGuard<'_, StoredFunctions> {
    stored.lock().unwrap_or_else(|e| e.into_inner())
}

impl FunctionStore {
    pub(crate) fn snapshot(&self) -> Arc<FunctionCatalogSnapshot> {
        Arc::clone(&self.current.read().unwrap_or_else(|e| e.into_inner()))
    }

    pub(crate) fn is_being_dropped(&self, id: FunctionId) -> bool {
        self.dropping
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&id)
    }

    fn add_dropping(&self, id: FunctionId) {
        self.dropping
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(id);
    }

    fn remove_dropping(&self, id: FunctionId) {
        let mut dropping = self.dropping.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(pos) = dropping.iter().position(|&x| x == id) {
            dropping.swap_remove(pos);
        }
    }

    fn publish(&self, defs: Vec<Arc<UdfDefinition>>) -> Arc<FunctionCatalogSnapshot> {
        static NEXT_VERSION: AtomicU64 = AtomicU64::new(1);
        let version = NEXT_VERSION.fetch_add(1, Ordering::Relaxed);
        let snap = Arc::new(FunctionCatalogSnapshot::from_defs(defs, version));
        *self.current.write().unwrap_or_else(|e| e.into_inner()) = Arc::clone(&snap);
        snap
    }

    #[cfg(test)]
    pub(crate) fn set_next_id_for_test(&self, next_id: u64) {
        lock(&self.stored).next_id = next_id;
    }

    #[cfg(test)]
    pub(crate) fn next_id_for_test(&self) -> u64 {
        lock(&self.stored).next_id
    }
}

pub(crate) fn functions_schema() -> TableSchema {
    let col = |name: &str, ty, nullable| ColumnDef::new(name, ty, nullable);
    TableSchema {
        table_id: TableId::FUNCTIONS,
        name: FUNCTIONS_TABLE_NAME.into(),
        version: 1,
        columns: vec![
            col("kind", DataType::Int64, false),
            col("function_id", DataType::Int64, false),
            col("name", DataType::VarChar, true),
            col("export", DataType::VarChar, true),
            col("parameters", DataType::VarBytes, true),
            col("return_type", DataType::Int64, true),
            col("immutable", DataType::Bool, true),
            col("memory_bytes", DataType::Int64, true),
            col("timeout_nanos", DataType::Int64, true),
            col("code", DataType::VarBytes, true),
        ],
    }
}

fn encode_next_id_row(next_id: u64) -> Vec<Value> {
    let mut row = vec![Value::Int64(KIND_NEXT_ID), Value::Int64(next_id as i64)];
    row.resize(10, Value::Null);
    row
}

fn encode_definition_row(def: &UdfDefinition) -> Vec<Value> {
    let params: Vec<u8> = def
        .signature
        .parameters()
        .iter()
        .map(|&s| s as u8)
        .collect();
    vec![
        Value::Int64(KIND_FUNCTION),
        Value::Int64(def.id.0 as i64),
        Value::VarChar(def.name.to_string()),
        Value::VarChar(def.export.to_string()),
        Value::VarBytes(params),
        Value::Int64(def.signature.result() as i64),
        Value::Bool(def.immutable),
        def.memory.map_or(Value::Null, |m| Value::Int64(m as i64)),
        def.timeout
            .map_or(Value::Null, |d| Value::Int64(d.as_nanos() as i64)),
        Value::VarBytes(def.code.to_vec()),
    ]
}

enum DecodedRow {
    NextId(u64),
    Function(UdfDefinition),
}

fn decode_row(row: &[Value]) -> Result<DecodedRow> {
    let corrupt = |msg: &str| Error::InvalidSchema(format!("corrupt function catalog row: {msg}"));
    let [
        Value::Int64(kind),
        Value::Int64(raw_id),
        name,
        export,
        params,
        return_type,
        immutable,
        memory_bytes,
        timeout_nanos,
        code,
    ] = row
    else {
        return Err(corrupt("unexpected column layout"));
    };
    if *raw_id <= 0 {
        return Err(corrupt("non-positive function ID"));
    }
    let id = *raw_id as u64;
    match *kind {
        KIND_NEXT_ID => {
            if !matches!(
                (
                    name,
                    export,
                    params,
                    return_type,
                    immutable,
                    memory_bytes,
                    timeout_nanos,
                    code
                ),
                (
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null
                )
            ) {
                return Err(corrupt("unexpected payload in next-ID row"));
            }
            if id > MAX_FUNCTION_ID + 1 {
                return Err(corrupt("next function ID out of range"));
            }
            Ok(DecodedRow::NextId(id))
        }
        KIND_FUNCTION => {
            if id > MAX_FUNCTION_ID {
                return Err(corrupt("function ID out of range"));
            }
            let Value::VarChar(name) = name else {
                return Err(corrupt("missing function name"));
            };
            if name.is_empty()
                || name != &name.to_ascii_lowercase()
                || is_builtin_function_name(name)
            {
                return Err(corrupt("invalid or reserved function name"));
            }
            let Value::VarChar(export) = export else {
                return Err(corrupt("missing export name"));
            };
            if export.is_empty()
                || export.len() > MAX_EXPORT_LEN
                || export.contains('\0')
                || export == "fdb_udf_init"
            {
                return Err(corrupt("invalid export name"));
            }
            let Value::VarBytes(param_bytes) = params else {
                return Err(corrupt("missing parameter types"));
            };
            if param_bytes.len() > 8 {
                return Err(corrupt("too many parameter types"));
            }
            let mut param_types = Vec::with_capacity(param_bytes.len());
            for &tag in param_bytes {
                param_types.push(ScalarType::from_u8(tag)?.to_data_type());
            }
            let Value::Int64(ret_tag) = return_type else {
                return Err(corrupt("missing return type"));
            };
            let ret_u8 =
                u8::try_from(*ret_tag).map_err(|_| corrupt("return type tag out of range"))?;
            let ret_type = ScalarType::from_u8(ret_u8)?.to_data_type();
            let signature = Signature::new(&param_types, ret_type)
                .map_err(|_| corrupt("invalid stored function signature"))?;
            let Value::Bool(immutable) = immutable else {
                return Err(corrupt("missing immutability flag"));
            };
            let memory = match memory_bytes {
                Value::Null => None,
                Value::Int64(v) if *v > 0 => {
                    let bytes =
                        usize::try_from(*v).map_err(|_| corrupt("memory limit overflow"))?;
                    if bytes > isize::MAX as usize {
                        return Err(corrupt("memory limit exceeds address space"));
                    }
                    Some(bytes)
                }
                _ => return Err(corrupt("invalid memory limit")),
            };
            let timeout = match timeout_nanos {
                Value::Null => None,
                Value::Int64(v) if *v > 0 => {
                    let dur = Duration::from_nanos(*v as u64);
                    if std::time::Instant::now().checked_add(dur).is_none() {
                        return Err(corrupt("timeout out of range"));
                    }
                    Some(dur)
                }
                _ => return Err(corrupt("invalid timeout limit")),
            };
            let Value::VarBytes(code_bytes) = code else {
                return Err(corrupt("missing function code"));
            };
            if code_bytes.is_empty() || code_bytes.len() > MAX_UDF_FILE {
                return Err(corrupt("stored function code size out of bounds"));
            }
            Ok(DecodedRow::Function(UdfDefinition {
                id: FunctionId(id),
                name: Arc::from(name.as_str()),
                export: Arc::from(export.as_str()),
                signature,
                immutable: *immutable,
                memory,
                timeout,
                code: Arc::from(code_bytes.as_slice()),
            }))
        }
        _ => Err(corrupt("unknown row kind")),
    }
}

/// Human-readable metadata-only description of one `fdb_functions` row for `pax-inspect`.
/// Never prints file bytes.
pub fn describe_function_row(row: &[Value]) -> String {
    match decode_row(row) {
        Ok(DecodedRow::NextId(next)) => format!("next function ID {next}"),
        Ok(DecodedRow::Function(def)) => {
            let params: Vec<&str> = def
                .signature
                .parameters()
                .iter()
                .map(|p| p.to_data_type().name())
                .collect();
            format!(
                "function '{}' (id={}, ({}) -> {}, export='{}', immutable={}, {} bytes)",
                def.name,
                def.id.0,
                params.join(", "),
                def.signature.result().to_data_type().name(),
                def.export,
                def.immutable,
                def.code.len()
            )
        }
        Err(_) => "damaged function catalog row".into(),
    }
}

pub(crate) fn normalize_function_name(raw: &str) -> Result<String> {
    if raw.is_empty() {
        return Err(Error::SqlPlan("function name cannot be empty".into()));
    }
    Ok(raw.to_ascii_lowercase())
}

impl UdfDefinition {
    pub(crate) fn info(&self) -> FunctionInfo {
        FunctionInfo {
            id: self.id,
            name: self.name.to_string(),
            parameters: self
                .signature
                .parameters()
                .iter()
                .map(|s| s.to_data_type())
                .collect(),
            return_type: self.signature.result().to_data_type(),
            export: self.export.to_string(),
            immutable: self.immutable,
            memory: self.memory,
            timeout: self.timeout,
            code_bytes: self.code.len(),
        }
    }
}

impl Database {
    /// Load all durable native function definitions on `Database::open` before rights, ordinary
    /// views, or materialized views load (N4.3).
    ///
    /// Fails closed on damaged metadata or ambiguous identities without inspecting ELF bytes or
    /// starting any UDF runtime machinery (NU-28).
    pub(crate) fn load_functions(&self) -> Result<()> {
        if !self.system_table_exists(TableId::FUNCTIONS) {
            return Ok(());
        }
        let txn = self.begin_txn();
        let row_ids = txn.system_row_ids(TableId::FUNCTIONS)?;
        if row_ids.is_empty() {
            return Ok(());
        }

        let mut next_id: Option<(u64, RowId)> = None;
        let mut defs: Vec<Arc<UdfDefinition>> = Vec::new();
        let mut rows_by_id: HashMap<FunctionId, RowId> = HashMap::new();
        let mut seen_names: HashMap<String, FunctionId> = HashMap::new();

        for row_id in row_ids {
            let Some(row) = txn.get_system(TableId::FUNCTIONS, row_id)? else {
                continue;
            };
            match decode_row(&row.values)? {
                DecodedRow::NextId(id) => {
                    if next_id.replace((id, row_id)).is_some() {
                        return Err(Error::InvalidSchema(
                            "corrupt function catalog: duplicate next-ID row".into(),
                        ));
                    }
                }
                DecodedRow::Function(def) => {
                    if rows_by_id.insert(def.id, row_id).is_some() {
                        return Err(Error::InvalidSchema(format!(
                            "corrupt function catalog: duplicate function ID {}",
                            def.id.0
                        )));
                    }
                    if seen_names.insert(def.name.to_string(), def.id).is_some() {
                        return Err(Error::InvalidSchema(format!(
                            "corrupt function catalog: duplicate function name '{}'",
                            def.name
                        )));
                    }
                    defs.push(Arc::new(def));
                }
            }
        }
        drop(txn);

        // Never reconstruct next_id from live rows alone (N4.2).
        let Some((loaded_next_id, next_id_row)) = next_id else {
            return Err(Error::InvalidSchema(
                "corrupt function catalog: missing next-ID row".into(),
            ));
        };
        for def in &defs {
            if def.id.0 >= loaded_next_id {
                return Err(Error::InvalidSchema(format!(
                    "corrupt function catalog: function ID {} >= next ID {loaded_next_id}",
                    def.id.0
                )));
            }
        }

        let mut stored = lock(&self.functions().stored);
        stored.next_id = loaded_next_id;
        stored.next_id_row = Some(next_id_row);
        stored.rows_by_id = rows_by_id;
        stored.unknown = None;
        self.functions().publish(defs);
        Ok(())
    }

    /// Snapshot of all live committed native function definitions.
    pub(crate) fn function_snapshot(&self) -> Arc<FunctionCatalogSnapshot> {
        self.functions().snapshot()
    }

    /// Metadata-only list of all committed native functions, sorted by name.
    /// Available even when `DbConfig.udf.enabled` is `false` (NU-28).
    pub fn list_functions(&self) -> Vec<FunctionInfo> {
        self.functions()
            .snapshot()
            .list()
            .iter()
            .map(|d| d.info())
            .collect()
    }

    /// Register a native scalar function from ELF bytes (NU-3, NU-14, NU-15, NU-28).
    ///
    /// Shared by Rust API and SQL `CREATE FUNCTION`. Checks enablement and metadata first,
    /// stages the definition privately in a system transaction before launching a disposable
    /// validator on the creating thread (counted against `udf.workers` without constructing a
    /// worker pool), reaps the validator outside the DDL critical section, then serializes
    /// publication, commits the definition and monotonic next ID together, syncs WAL, and
    /// publishes the updated snapshot.
    pub fn create_function(&self, function: &FunctionSpec, file: &[u8]) -> Result<()> {
        if !self.udf_runtime().is_enabled() {
            return Err(Error::UdfUnavailable {
                reason: UdfUnavailableReason::Disabled,
            });
        }
        #[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
        {
            let _ = (function, file);
            return Err(Error::UdfUnavailable {
                reason: UdfUnavailableReason::UnsupportedPlatform,
            });
        }
        #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
        {
            let name = normalize_function_name(&function.name)?;
            if is_builtin_function_name(&name) {
                return Err(Error::SqlPlan(format!(
                    "function name '{name}' conflicts with a built-in function"
                )));
            }
            let signature = function.validate_signature()?;
            function.validate_limits()?;
            let export = function.export.as_deref().unwrap_or(&name);
            if export.is_empty()
                || export.len() > MAX_EXPORT_LEN
                || export.contains('\0')
                || export == "fdb_udf_init"
            {
                return Err(Error::InvalidFunction {
                    function: name,
                    reason: InvalidFunctionReason::MissingExport,
                });
            }
            if file.is_empty() || file.len() > MAX_UDF_FILE {
                return Err(Error::InvalidFunction {
                    function: name,
                    reason: InvalidFunctionReason::InvalidFile,
                });
            }
            if self.functions().snapshot().get_by_name(&name).is_some() {
                return Err(Error::SqlPlan(format!("function '{name}' already exists")));
            }
            let (provisional_id, staged_seq) = {
                let stored = lock(&self.functions().stored);
                stored.check_known()?;
                if stored.next_id > MAX_FUNCTION_ID {
                    return Err(Error::InvalidSchema(
                        "function IDs have been exhausted".into(),
                    ));
                }
                (FunctionId(stored.next_id), stored.mutation_seq)
            };

            // Create hidden system table lazily before staging.
            if !self.system_table_exists(TableId::FUNCTIONS) {
                self.create_system_table(functions_schema())?;
            }

            let code: Arc<[u8]> = Arc::from(file);
            let provisional_def = UdfDefinition {
                id: provisional_id,
                name: Arc::from(name.as_str()),
                export: Arc::from(export),
                signature: signature.clone(),
                immutable: function.immutable,
                memory: function.memory,
                timeout: function.timeout,
                code: Arc::clone(&code),
            };

            // Stage privately in an uncommitted system transaction BEFORE starting the validator.
            let mut stage_txn = self.begin_txn();
            let staged_row_id = stage_txn
                .insert_system(TableId::FUNCTIONS, encode_definition_row(&provisional_def))?;

            #[cfg(test)]
            if let Err(err) = self.run_test_function_ddl_hook("staged") {
                let _ = stage_txn.abort();
                return Err(err);
            }

            // Disposable validator runs on the creating thread outside the publication lock and
            // is reaped before `validate` returns.
            if let Err(err) = self.udf_runtime().validate(
                &name,
                file,
                export,
                signature.result(),
                function.memory,
                function.timeout,
                None,
            ) {
                let _shield = crate::exec::stop::shield();
                let _ = stage_txn.abort();
                return Err(err);
            }

            #[cfg(test)]
            if let Err(err) = self.run_test_function_ddl_hook("validated") {
                let _shield = crate::exec::stop::shield();
                let _ = stage_txn.abort();
                return Err(err);
            }

            // Serialize publication, recheck names & IDs, commit definition + next ID together,
            // sync WAL, then publish.
            if let Err(err) = crate::exec::stop::check() {
                let _shield = crate::exec::stop::shield();
                let _ = stage_txn.abort();
                return Err(err);
            }
            let mut stored = lock(&self.functions().stored);
            if let Err(err) = stored.check_known() {
                let _shield = crate::exec::stop::shield();
                let _ = stage_txn.abort();
                return Err(err);
            }
            let current = self.functions().snapshot();
            if current.get_by_name(&name).is_some() {
                let _shield = crate::exec::stop::shield();
                let _ = stage_txn.abort();
                return Err(Error::SqlPlan(format!("function '{name}' already exists")));
            }
            if stored.next_id > MAX_FUNCTION_ID {
                let _shield = crate::exec::stop::shield();
                let _ = stage_txn.abort();
                return Err(Error::InvalidSchema(
                    "function IDs have been exhausted".into(),
                ));
            }

            let _commit_shield = crate::exec::stop::shield();
            let assigned_id = FunctionId(stored.next_id);
            let new_next_id = stored.next_id + 1;
            let final_def = Arc::new(UdfDefinition {
                id: assigned_id,
                name: Arc::from(name.as_str()),
                export: Arc::from(export),
                signature,
                immutable: function.immutable,
                memory: function.memory,
                timeout: function.timeout,
                code,
            });

            let (commit_txn, def_row_id, new_next_row) =
                if stored.mutation_seq == staged_seq && assigned_id == provisional_id {
                    // Uncontended fast path: reuse the already-staged 4 MiB row directly.
                    if let Some(old_next) = stored.next_id_row
                        && !stage_txn.delete_system(TableId::FUNCTIONS, old_next)?
                    {
                        let _ = stage_txn.abort();
                        return Err(Error::InvalidSchema(
                            "function catalog next-ID row disappeared".into(),
                        ));
                    }
                    let next_row = stage_txn
                        .insert_system(TableId::FUNCTIONS, encode_next_id_row(new_next_id))?;
                    (stage_txn, staged_row_id, next_row)
                } else {
                    // Another concurrent function DDL committed during validation: re-stage with
                    // the newly allocated permanent ID against a fresh snapshot.
                    let _ = stage_txn.abort();
                    let mut pub_txn = self.begin_txn();
                    let row_id = pub_txn
                        .insert_system(TableId::FUNCTIONS, encode_definition_row(&final_def))?;
                    if let Some(old_next) = stored.next_id_row
                        && !pub_txn.delete_system(TableId::FUNCTIONS, old_next)?
                    {
                        let _ = pub_txn.abort();
                        return Err(Error::InvalidSchema(
                            "function catalog next-ID row disappeared".into(),
                        ));
                    }
                    let next_row = pub_txn
                        .insert_system(TableId::FUNCTIONS, encode_next_id_row(new_next_id))?;
                    (pub_txn, row_id, next_row)
                };

            stored.unknown =
                Some("a function catalog change was interrupted, reopen the database".into());
            match commit_txn.commit() {
                Ok(_) | Err(Error::CommittedWithDegradedCdc { .. }) => {}
                Err(err) => {
                    if !matches!(err, Error::CommitOutcomeUnknown { .. }) {
                        stored.unknown = None;
                    }
                    return Err(err);
                }
            }
            #[cfg(test)]
            self.run_test_function_ddl_hook("before_sync")?;
            self.sync_commits()?;
            #[cfg(test)]
            self.run_test_function_ddl_hook("after_sync")?;
            stored.unknown = None;
            stored.next_id = new_next_id;
            stored.next_id_row = Some(new_next_row);
            stored.rows_by_id.insert(assigned_id, def_row_id);
            stored.mutation_seq += 1;

            let mut next_defs: Vec<Arc<UdfDefinition>> = current.list().to_vec();
            next_defs.push(final_def);
            self.functions().publish(next_defs);
            Ok(())
        }
    }

    /// Drop a native scalar function by name (NU-15, NU-28).
    ///
    /// Works even when `DbConfig.udf.enabled` is `false`. Refuses if any view depends on it.
    /// Keeps the monotonic `NextId` row intact. On dropping the last function, retires the ID
    /// and tears down the UDF worker pool and background threads before returning.
    pub fn drop_function(&self, name: &str) -> Result<()> {
        self.drop_function_impl(name, false)
    }

    pub(crate) fn drop_function_if_exists(&self, name: &str, if_exists: bool) -> Result<()> {
        self.drop_function_impl(name, if_exists)
    }

    fn drop_function_impl(&self, raw_name: &str, if_exists: bool) -> Result<()> {
        let name = normalize_function_name(raw_name)?;
        let (dropped_id, was_last) = {
            let mut stored = lock(&self.functions().stored);
            stored.check_known()?;
            let current = self.functions().snapshot();
            let Some(def) = current.get_by_name(&name).cloned() else {
                if if_exists {
                    return Ok(());
                }
                return Err(Error::SqlPlan(format!("function '{name}' does not exist")));
            };

            struct DroppingGuard<'a>(&'a FunctionStore, FunctionId);
            impl Drop for DroppingGuard<'_> {
                fn drop(&mut self) {
                    self.0.remove_dropping(self.1);
                }
            }
            self.functions().add_dropping(def.id);
            let _drop_guard = DroppingGuard(self.functions(), def.id);

            // Drain any in-flight view creation under `commit_ddl_gate` and verify no view uses
            // this function (live or blocked).
            self.with_ddl_write_gate(|| self.check_no_views_use_function(def.id, &def.name))?;
            crate::exec::stop::check()?;
            let _commit_shield = crate::exec::stop::shield();

            let Some(&row_id) = stored.rows_by_id.get(&def.id) else {
                return Err(Error::InvalidSchema(
                    "function catalog definition row missing".into(),
                ));
            };
            let mut txn = self.begin_txn();
            if !txn.delete_system(TableId::FUNCTIONS, row_id)? {
                let _ = txn.abort();
                return Err(Error::InvalidSchema(
                    "function catalog definition row disappeared".into(),
                ));
            }
            stored.unknown =
                Some("a function catalog drop was interrupted, reopen the database".into());
            match txn.commit() {
                Ok(_) | Err(Error::CommittedWithDegradedCdc { .. }) => {}
                Err(err) => {
                    if !matches!(err, Error::CommitOutcomeUnknown { .. }) {
                        stored.unknown = None;
                    }
                    return Err(err);
                }
            }
            self.sync_commits()?;
            stored.unknown = None;
            stored.rows_by_id.remove(&def.id);
            stored.mutation_seq += 1;

            let next_defs: Vec<Arc<UdfDefinition>> = current
                .list()
                .iter()
                .filter(|d| d.id != def.id)
                .cloned()
                .collect();
            let snap = self.functions().publish(next_defs);
            (def.id, snap.is_empty())
        };

        // Release all catalog locks BEFORE retiring workers, cleaning up rights, joining pool
        // threads, or vacuuming.
        let _cleanup_shield = crate::exec::stop::shield();
        self.udf_runtime().retire_function(dropped_id);
        self.remove_rights_to_dropped();
        if was_last {
            self.udf_runtime().shutdown_pool();
        }
        let _ = self.vacuum_system_table(TableId::FUNCTIONS);
        Ok(())
    }

    /// Dependency check before dropping a function (called under `commit_ddl_gate.write()`).
    /// Covers ordinary views, durable cataloged materialized views (including blocked views),
    /// and live registered (including in-memory) materialized views.
    pub(crate) fn check_no_views_use_function(
        &self,
        function_id: FunctionId,
        name: &str,
    ) -> Result<()> {
        if let Some(view) = self.view_using_function(function_id) {
            return Err(Error::SqlExec(format!(
                "cannot drop function '{name}' because view '{view}' depends on it"
            )));
        }
        Ok(())
    }
}

#[cfg(all(test, target_os = "linux", target_arch = "x86_64"))]
mod tests {
    use super::*;
    use crate::DbConfig;
    use crate::udf::Launcher;
    use std::path::{Path, PathBuf};
    use std::process::Command;
    use std::sync::OnceLock;
    use std::sync::atomic::{AtomicBool, AtomicUsize};

    fn worker_bin() -> PathBuf {
        let exe = std::env::current_exe().unwrap();
        let direct = exe.with_file_name("fdb-udf-worker");
        if direct.is_file() {
            return direct;
        }
        for dir in exe.ancestors().skip(1) {
            let candidate = dir.join("fdb-udf-worker");
            if candidate.is_file() {
                return candidate;
            }
        }
        panic!("missing fdb-udf-worker beside or above {}", exe.display());
    }

    fn rust_fixture() -> &'static [u8] {
        static BYTES: OnceLock<Vec<u8>> = OnceLock::new();
        BYTES.get_or_init(|| {
            let root = Path::new(env!("CARGO_MANIFEST_DIR"));
            let out =
                std::env::temp_dir().join(format!("fdb_udf_store_unit_fix_{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&out);
            crate::private_fs::create_dir_all(&out).unwrap();
            assert!(
                Command::new("sh")
                    .arg(root.join("crates/fdb-udf/fixtures/build.sh"))
                    .arg(&out)
                    .arg("x86-64")
                    .status()
                    .unwrap()
                    .success()
            );
            let bytes = std::fs::read(out.join("rust.so")).unwrap();
            let _ = std::fs::remove_dir_all(&out);
            bytes
        })
    }

    fn test_dir(name: &str) -> PathBuf {
        static SEQ: AtomicUsize = AtomicUsize::new(1);
        let dir = std::env::temp_dir().join(format!(
            "fdb_udf_store_{name}_{}_{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        crate::private_fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn enabled_cfg() -> DbConfig {
        let mut cfg = DbConfig::default();
        cfg.udf.enabled = true;
        cfg.udf.launcher = Some(Arc::new(Launcher {
            executable: Some(worker_bin()),
        }));
        cfg
    }

    fn gross_spec(name: &str) -> FunctionSpec {
        FunctionSpec {
            name: name.into(),
            parameters: vec![DataType::Int64, DataType::Int64],
            return_type: DataType::Int64,
            export: Some("gross".into()),
            immutable: true,
            memory: None,
            timeout: None,
        }
    }

    #[test]
    fn validator_starts_only_after_staging_and_failure_between_validation_and_publish_rolls_back() {
        let dir = test_dir("stage_and_hook");
        let db = Database::open(&dir, enabled_cfg()).unwrap();

        // Fail at "staged" -> validator must never launch!
        let saw_staged = Arc::new(AtomicBool::new(false));
        let saw_staged_c = Arc::clone(&saw_staged);
        db.set_test_function_ddl_hook(Some(Box::new(move |step| {
            if step == "staged" {
                saw_staged_c.store(true, Ordering::Release);
                return Err(Error::Unsupported("injected staging failure".into()));
            }
            Ok(())
        })));
        assert!(
            db.create_function(&gross_spec("f1"), rust_fixture())
                .is_err()
        );
        assert!(saw_staged.load(Ordering::Acquire));
        assert_eq!(db.udf_runtime().runtime_activity().launcher_calls, 0);
        assert!(db.list_functions().is_empty());

        // Fail at "validated" (between validation and publication) -> staged txn rolled back,
        // no ghost definition in memory or after reopen!
        db.set_test_function_ddl_hook(Some(Box::new(|step| {
            if step == "validated" {
                return Err(Error::Unsupported(
                    "injected post-validation failure".into(),
                ));
            }
            Ok(())
        })));
        assert!(
            db.create_function(&gross_spec("f1"), rust_fixture())
                .is_err()
        );
        assert_eq!(db.udf_runtime().runtime_activity().launcher_calls, 1);
        assert!(!db.udf_runtime().has_pool_threads());
        assert!(db.list_functions().is_empty());
        assert_eq!(db.functions().next_id_for_test(), 1);
        drop(db);

        let db = Database::open(&dir, enabled_cfg()).unwrap();
        assert!(db.list_functions().is_empty());
        assert_eq!(db.functions().next_id_for_test(), 1);
        assert_eq!(db.udf_runtime().runtime_activity().launcher_calls, 0);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn refusal_at_function_id_limit_leaves_state_unchanged() {
        let dir = test_dir("id_limit");
        let db = Database::open(&dir, enabled_cfg()).unwrap();
        db.functions().set_next_id_for_test(MAX_FUNCTION_ID);
        db.create_function(&gross_spec("last_fn"), rust_fixture())
            .unwrap();
        assert_eq!(db.list_functions()[0].id, FunctionId(MAX_FUNCTION_ID));
        assert_eq!(db.functions().next_id_for_test(), MAX_FUNCTION_ID + 1);

        let before = db.udf_runtime().runtime_activity().launcher_calls;
        let err = db.create_function(&gross_spec("over_limit"), rust_fixture());
        assert!(
            matches!(err, Err(Error::InvalidSchema(ref m)) if m.contains("exhausted")),
            "expected ID exhaustion, got {err:?}"
        );
        // Must refuse BEFORE launching validator!
        assert_eq!(db.udf_runtime().runtime_activity().launcher_calls, before);
        drop(db);

        // Survives reopen and stays exhausted.
        let db = Database::open(&dir, enabled_cfg()).unwrap();
        assert_eq!(db.list_functions().len(), 1);
        assert_eq!(db.functions().next_id_for_test(), MAX_FUNCTION_ID + 1);
        assert!(
            db.create_function(&gross_spec("still_over"), rust_fixture())
                .is_err()
        );
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn interrupted_sync_marks_catalog_unknown_until_reopen_resolves_durability() {
        let dir = test_dir("sync_hook");
        let db = Database::open(&dir, enabled_cfg()).unwrap();
        db.set_test_function_ddl_hook(Some(Box::new(|step| {
            if step == "before_sync" {
                return Err(Error::Io(std::io::Error::other(
                    "simulated crash before sync",
                )));
            }
            Ok(())
        })));
        assert!(
            db.create_function(&gross_spec("f1"), rust_fixture())
                .is_err()
        );
        db.set_test_function_ddl_hook(None);
        // Until reopened, further mutations fail closed because commit durability is unknown.
        assert!(matches!(
            db.create_function(&gross_spec("f2"), rust_fixture()),
            Err(Error::InvalidSchema(_))
        ));
        drop(db);

        // Reopen recovers the WAL-committed row cleanly with monotonic next_id = 2.
        let db = Database::open(&dir, enabled_cfg()).unwrap();
        let fns = db.list_functions();
        assert_eq!(fns.len(), 1);
        assert_eq!(fns[0].name, "f1");
        assert_eq!(fns[0].id, FunctionId(1));
        assert_eq!(db.functions().next_id_for_test(), 2);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn damaged_function_catalog_fails_closed_on_reopen() {
        // Case 1: missing NextId row while a live function row exists -> must NOT reconstruct!
        let dir = test_dir("corrupt_missing_next_id");
        {
            let db = Database::open(&dir, enabled_cfg()).unwrap();
            db.create_function(&gross_spec("f1"), rust_fixture())
                .unwrap();
            let next_row = lock(&db.functions().stored).next_id_row.unwrap();
            let mut txn = db.begin_txn();
            assert!(txn.delete_system(TableId::FUNCTIONS, next_row).unwrap());
            txn.commit().unwrap();
            db.sync_commits().unwrap();
        }
        assert!(matches!(
            Database::open(&dir, DbConfig::default()),
            Err(Error::InvalidSchema(m)) if m.contains("next-ID")
        ));
        let _ = std::fs::remove_dir_all(&dir);

        // Case 2: duplicate function name (ambiguous identity) -> fail closed.
        let dir2 = test_dir("corrupt_dup_name");
        {
            let db = Database::open(&dir2, enabled_cfg()).unwrap();
            db.create_function(&gross_spec("f1"), rust_fixture())
                .unwrap();
            let dup = UdfDefinition {
                id: FunctionId(99),
                name: "f1".into(),
                export: "gross".into(),
                signature: Signature::new(&[DataType::Int64, DataType::Int64], DataType::Int64)
                    .unwrap(),
                immutable: true,
                memory: None,
                timeout: None,
                code: Arc::from(rust_fixture()),
            };
            let mut txn = db.begin_txn();
            txn.insert_system(TableId::FUNCTIONS, encode_definition_row(&dup))
                .unwrap();
            txn.commit().unwrap();
            db.sync_commits().unwrap();
        }
        assert!(matches!(
            Database::open(&dir2, DbConfig::default()),
            Err(Error::InvalidSchema(_))
        ));
        let _ = std::fs::remove_dir_all(&dir2);

        // Case 3: bogus metadata row (built-in name) -> fail closed.
        let dir3 = test_dir("corrupt_builtin_name");
        {
            let db = Database::open(&dir3, enabled_cfg()).unwrap();
            db.create_function(&gross_spec("f1"), rust_fixture())
                .unwrap();
            let mut txn = db.begin_txn();
            let mut bad = encode_next_id_row(10);
            bad[0] = Value::Int64(KIND_FUNCTION);
            bad[2] = Value::VarChar("lower".into());
            txn.insert_system(TableId::FUNCTIONS, bad).unwrap();
            txn.commit().unwrap();
            db.sync_commits().unwrap();
        }
        assert!(matches!(
            Database::open(&dir3, DbConfig::default()),
            Err(Error::InvalidSchema(_))
        ));
        let _ = std::fs::remove_dir_all(&dir3);
    }
}
