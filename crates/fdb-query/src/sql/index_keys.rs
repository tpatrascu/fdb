//! Which keys of an index a statement reads.

use std::fmt;

use crate::sql::expr::BoundExpr;
use crate::types::{DataType, IndexId};

/// The most ranges of an index that one scan reads. With more, it reads the table.
pub const MAX_KEY_RANGES: usize = 64;

/// The values of one of the first columns of a key.
#[derive(Debug, Clone, PartialEq)]
pub enum KeyColumn<E> {
    /// `column = value`
    Is(E),
    /// `column IN (values)`
    In(Vec<E>),
    /// `column = ANY(array)`
    Any(E),
    /// `column IS NULL`
    Null,
}

impl<E> KeyColumn<E> {
    pub fn values(&self) -> &[E] {
        match self {
            Self::Is(value) | Self::Any(value) => std::slice::from_ref(value),
            Self::In(values) => values,
            Self::Null => &[],
        }
    }

    fn try_map<T, F>(&self, map: &mut impl FnMut(&E) -> Result<T, F>) -> Result<KeyColumn<T>, F> {
        Ok(match self {
            Self::Is(value) => KeyColumn::Is(map(value)?),
            Self::In(values) => KeyColumn::In(values.iter().map(map).collect::<Result<_, _>>()?),
            Self::Any(array) => KeyColumn::Any(map(array)?),
            Self::Null => KeyColumn::Null,
        })
    }
}

/// The values of the first columns of an index, and a range of the column after them. There is one
/// range of keys for each combination of the values. Which ones these are is worked out when the
/// statement runs, because values can be parameters.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexKeys<E> {
    /// The types of all columns that are used here.
    pub types: Vec<DataType>,
    pub columns: Vec<KeyColumn<E>>,
    /// The bounds of the next column, and whether they are part of the range.
    pub lower: Option<(E, bool)>,
    pub upper: Option<(E, bool)>,
    /// A pattern of `LIKE` for the next column, instead of bounds. The range has all texts that
    /// begin like the pattern does before its first wildcard.
    pub like: Option<E>,
    /// The next column is not `NULL`. Only without bounds and pattern, which exclude it as well.
    pub not_null: bool,
}

impl<E> IndexKeys<E> {
    pub fn new(types: Vec<DataType>, columns: Vec<KeyColumn<E>>) -> Self {
        Self {
            types,
            columns,
            lower: None,
            upper: None,
            like: None,
            not_null: false,
        }
    }

    pub fn has_range(&self) -> bool {
        self.lower.is_some() || self.upper.is_some() || self.like.is_some()
    }

    /// Whether these are all entries with one value for each column.
    pub fn is_one_value(&self) -> bool {
        !self.has_range()
            && !self.not_null
            && self.columns.iter().all(|c| matches!(c, KeyColumn::Is(_)))
    }

    fn bounds(&self) -> impl Iterator<Item = &E> {
        let bounds = [&self.lower, &self.upper].into_iter().flatten();
        bounds.map(|(value, _)| value).chain(&self.like)
    }

    pub fn values(&self) -> impl Iterator<Item = &E> {
        let columns = self.columns.iter().flat_map(KeyColumn::values);
        columns.chain(self.bounds())
    }

    /// The values that can match anything from nothing to the whole table. Without knowing them,
    /// nobody can say whether the index is worth it.
    pub fn open_values(&self) -> impl Iterator<Item = &E> {
        let arrays = self.columns.iter().filter_map(|column| match column {
            KeyColumn::Any(array) => Some(array),
            _ => None,
        });
        arrays.chain(self.bounds())
    }

    /// How many ranges there are at most, if it does not depend on the values.
    pub fn count(&self) -> Option<usize> {
        self.columns.iter().try_fold(1usize, |count, column| {
            Some(count.saturating_mul(match column {
                KeyColumn::Is(_) | KeyColumn::Null => 1,
                KeyColumn::In(values) => values.len(),
                KeyColumn::Any(_) => return None,
            }))
        })
    }

    /// Whether both are the same, with `is_same` for values.
    pub fn is_same(&self, other: &Self, is_same: impl Fn(&E, &E) -> bool) -> bool {
        let shape = |keys: &Self| {
            let columns = keys.columns.iter();
            let columns: Vec<_> = columns
                .map(|column| (std::mem::discriminant(column), column.values().len()))
                .collect();
            let bound = |bound: &Option<(E, bool)>| bound.as_ref().map(|(_, inclusive)| *inclusive);
            (
                columns,
                bound(&keys.lower),
                bound(&keys.upper),
                keys.like.is_some(),
                keys.not_null,
            )
        };
        shape(self) == shape(other)
            && self
                .values()
                .zip(other.values())
                .all(|(a, b)| is_same(a, b))
    }

    pub fn try_map<T, F>(
        &self,
        mut map: impl FnMut(&E) -> Result<T, F>,
    ) -> Result<IndexKeys<T>, F> {
        let columns = self.columns.iter().map(|c| c.try_map(&mut map));
        let columns = columns.collect::<Result<_, _>>()?;
        let mut bound = |bound: &Option<(E, bool)>| match bound {
            Some((value, inclusive)) => Ok(Some((map(value)?, *inclusive))),
            None => Ok(None),
        };
        let (lower, upper) = (bound(&self.lower)?, bound(&self.upper)?);
        Ok(IndexKeys {
            types: self.types.clone(),
            columns,
            lower,
            upper,
            like: self.like.as_ref().map(map).transpose()?,
            not_null: self.not_null,
        })
    }
}

/// The order in which an index scan returns its rows.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IndexOrder {
    /// From the last entry to the first one.
    pub reverse: bool,
    /// The rows are ordered by the columns of the index after this many. Several ranges differ in the
    /// first ones, and are merged. With 0, they are read one after the other.
    pub after: usize,
    /// If not 0, one row for each combination of values in so many of the first columns is enough.
    pub groups: usize,
    /// After so many entries, read the table instead of looking for more groups.
    pub most: usize,
}

/// For `EXPLAIN`.
impl fmt::Display for IndexOrder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.after > 0 {
            f.write_str(", merged")?;
        }
        if self.reverse {
            f.write_str(", backwards")?;
        }
        if self.groups > 0 {
            write!(
                f,
                ", first of each group={}, most={}",
                self.groups, self.most
            )?;
        }
        Ok(())
    }
}

/// A further index that a scan reads for a condition with `OR`.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexPart<E> {
    pub index_id: IndexId,
    pub index_name: String,
    pub keys: IndexKeys<E>,
}

impl<E> IndexPart<E> {
    pub fn try_map<T, F>(&self, map: impl FnMut(&E) -> Result<T, F>) -> Result<IndexPart<T>, F> {
        Ok(IndexPart {
            index_id: self.index_id,
            index_name: self.index_name.clone(),
            keys: self.keys.try_map(map)?,
        })
    }
}

/// For `EXPLAIN`.
impl fmt::Display for IndexKeys<BoundExpr> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut separator = "";
        if !self.columns.is_empty() {
            f.write_str("eq_prefix=[")?;
            for (i, column) in self.columns.iter().enumerate() {
                let comma = if i == 0 { "" } else { ", " };
                match column {
                    KeyColumn::Is(value) => write!(f, "{comma}{value}")?,
                    KeyColumn::In(values) => {
                        let values: Vec<_> = values.iter().map(ToString::to_string).collect();
                        write!(f, "{comma}IN ({})", values.join(", "))?;
                    }
                    KeyColumn::Any(array) => write!(f, "{comma}ANY({array})")?,
                    KeyColumn::Null => write!(f, "{comma}IS NULL")?,
                }
            }
            f.write_str("]")?;
            separator = ", ";
        }
        if let Some(pattern) = &self.like {
            write!(f, "{separator}range=LIKE {pattern}")?;
        } else if self.has_range() {
            write!(f, "{separator}range=")?;
            match &self.lower {
                Some((value, inclusive)) => {
                    write!(f, "{}{value}", if *inclusive { "[" } else { "(" })?;
                }
                None => f.write_str("(..")?,
            }
            match &self.upper {
                Some((value, inclusive)) => {
                    write!(f, ",{value}{}", if *inclusive { "]" } else { ")" })?;
                }
                None => f.write_str(",..)")?,
            }
        } else if self.not_null {
            write!(f, "{separator}range=NOT NULL")?;
        }
        Ok(())
    }
}
