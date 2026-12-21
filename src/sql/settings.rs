//! Per-session runtime settings (`SES-1`: `SET` / `RESET` / `SHOW` and `SqlSession` API).
//!
//! Settings live on [`crate::sql::SqlSession`], are never persisted to disk, and are allowed
//! inside explicit transactions. `SET LOCAL` writes to a transaction-scoped override map that is
//! discarded on `COMMIT` or `ROLLBACK`.

use std::collections::HashMap;
use std::sync::Arc;

use crate::error::{Error, Result};
use crate::exec::pipeline::DEFAULT_MAX_RECURSION_ROUNDS;
use crate::exec::{ExecutionConfig, MAX_WORKER_THREADS, MemoryManager};
use crate::types::Value;

/// Minimum allowed `statement_memory_limit_bytes` when the database limit is at least this large
/// (64 KiB). If the database itself was opened with a smaller limit, that limit acts as the floor.
pub const MIN_STATEMENT_MEMORY_LIMIT_BYTES: usize = 64 * 1024;

/// Supported session configuration keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum SettingKey {
    MaxRecursionRounds,
    MaxRecursionRows,
    MultiwayJoin,
    RandomSeed,
    RecursiveLazyBuildThreshold,
    StatementMemoryLimitBytes,
    WorkerThreads,
}

impl SettingKey {
    /// All supported settings in canonical alphabetical order (used by `SHOW ALL`).
    pub const ALL: [SettingKey; 7] = [
        SettingKey::MaxRecursionRounds,
        SettingKey::MaxRecursionRows,
        SettingKey::MultiwayJoin,
        SettingKey::RandomSeed,
        SettingKey::RecursiveLazyBuildThreshold,
        SettingKey::StatementMemoryLimitBytes,
        SettingKey::WorkerThreads,
    ];

    /// Resolve a setting name case-insensitively.
    pub fn from_name(name: &str) -> Result<Self> {
        match name.to_ascii_lowercase().as_str() {
            "max_recursion_rounds" => Ok(Self::MaxRecursionRounds),
            "max_recursion_rows" => Ok(Self::MaxRecursionRows),
            "multiway_join" => Ok(Self::MultiwayJoin),
            "random_seed" => Ok(Self::RandomSeed),
            "recursive_lazy_build_threshold" => Ok(Self::RecursiveLazyBuildThreshold),
            "statement_memory_limit_bytes" => Ok(Self::StatementMemoryLimitBytes),
            "worker_threads" => Ok(Self::WorkerThreads),
            _ => Err(Error::SqlPlan(format!(
                "unrecognized configuration parameter '{name}'"
            ))),
        }
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::MaxRecursionRounds => "max_recursion_rounds",
            Self::MaxRecursionRows => "max_recursion_rows",
            Self::MultiwayJoin => "multiway_join",
            Self::RandomSeed => "random_seed",
            Self::RecursiveLazyBuildThreshold => "recursive_lazy_build_threshold",
            Self::StatementMemoryLimitBytes => "statement_memory_limit_bytes",
            Self::WorkerThreads => "worker_threads",
        }
    }

    pub const fn description(self) -> &'static str {
        match self {
            Self::MaxRecursionRounds => {
                "Maximum number of non-empty recursion rounds per WITH RECURSIVE evaluation."
            }
            Self::MaxRecursionRows => {
                "Maximum cumulative rows produced per WITH RECURSIVE evaluation (0 = unlimited)."
            }
            Self::MultiwayJoin => {
                "Worst-case optimal multiway join for cyclic inner joins: 'auto' (cost-based), \
                 'on' (always for a cyclic core of 3+ inputs) or 'off' (binary joins only)."
            }
            Self::RandomSeed => {
                "Optional deterministic PRNG seed in [-1.0, 1.0] (NULL = unseeded)."
            }
            Self::RecursiveLazyBuildThreshold => {
                "Fraction in [0.0, 1.0] of an indexed table's rows that a recursive frontier may \
                 reach before index probes switch to a hash table (0.0 = always hash, 1.0 = always probe)."
            }
            Self::StatementMemoryLimitBytes => {
                "Per-statement OLAP execution memory limit in bytes (<= database memory_limit_bytes)."
            }
            Self::WorkerThreads => {
                "Parallel pipeline worker threads per statement (1..=database worker_threads)."
            }
        }
    }

    /// Whether changing this setting can invalidate cached physical plans.
    ///
    /// Only `multiway_join` steers the optimizer. `recursive_lazy_build_threshold` is read at
    /// each round boundary by the recursion driver, which carries both join modes in the plan.
    pub const fn affects_planning(self) -> bool {
        matches!(self, Self::MultiwayJoin)
    }
}

/// When the optimizer may replace a cyclic inner-join core by a `MultiwayJoin` (ENG-8).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MultiwayJoinMode {
    /// Choose it when its AGM-bounded cost beats the best binary plan.
    #[default]
    Auto,
    /// Always use it for a cyclic core of three or more inputs.
    On,
    /// Never use it.
    Off,
}

impl MultiwayJoinMode {
    pub const fn name(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::On => "on",
            Self::Off => "off",
        }
    }
}

/// Typed validated value for a [`SettingKey`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SettingValue {
    MaxRecursionRounds(usize),
    MaxRecursionRows(u64),
    MultiwayJoin(MultiwayJoinMode),
    RandomSeed(Option<f64>),
    RecursiveLazyBuildThreshold(f64),
    StatementMemoryLimitBytes(usize),
    WorkerThreads(usize),
}

impl SettingValue {
    pub fn to_sql_value(self) -> Value {
        match self {
            Self::MaxRecursionRounds(n) => {
                i64::try_from(n).map_or(Value::UInt64(n as u64), Value::Int64)
            }
            Self::MaxRecursionRows(n) => i64::try_from(n).map_or(Value::UInt64(n), Value::Int64),
            Self::MultiwayJoin(m) => Value::VarChar(m.name().into()),
            Self::RandomSeed(Some(f)) => Value::Float64(f),
            Self::RandomSeed(None) => Value::Null,
            Self::RecursiveLazyBuildThreshold(f) => Value::Float64(f),
            Self::StatementMemoryLimitBytes(n) => {
                i64::try_from(n).map_or(Value::UInt64(n as u64), Value::Int64)
            }
            Self::WorkerThreads(n) => Value::Int64(n as i64),
        }
    }

    /// String representation for `SHOW <name>` and `SHOW ALL` (nullable `VarChar` column).
    pub fn to_show_value(self) -> Value {
        match self {
            Self::MaxRecursionRounds(n) => Value::VarChar(n.to_string()),
            Self::MaxRecursionRows(n) => Value::VarChar(n.to_string()),
            Self::MultiwayJoin(m) => Value::VarChar(m.name().into()),
            Self::RandomSeed(Some(f)) => Value::VarChar(f.to_string()),
            Self::RandomSeed(None) => Value::Null,
            Self::RecursiveLazyBuildThreshold(f) => Value::VarChar(f.to_string()),
            Self::StatementMemoryLimitBytes(n) => Value::VarChar(n.to_string()),
            Self::WorkerThreads(n) => Value::VarChar(n.to_string()),
        }
    }
}

/// Effective execution-time settings snapshot passed into [`crate::exec::pipeline::ExecContext`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SessionExecSettings {
    pub max_recursion_rounds: usize,
    pub max_recursion_rows: u64,
    pub random_seed: Option<f64>,
    pub recursive_lazy_build_threshold: f64,
}

impl SessionExecSettings {
    pub(crate) fn from_config(config: &ExecutionConfig) -> Self {
        Self {
            max_recursion_rounds: config.max_recursion_rounds,
            max_recursion_rows: config.max_recursion_rows,
            random_seed: None,
            recursive_lazy_build_threshold: config.recursive_lazy_build_threshold,
        }
    }
}

impl Default for SessionExecSettings {
    fn default() -> Self {
        Self {
            max_recursion_rounds: DEFAULT_MAX_RECURSION_ROUNDS,
            max_recursion_rows: 0,
            random_seed: None,
            recursive_lazy_build_threshold:
                crate::exec::pipeline::DEFAULT_RECURSIVE_LAZY_BUILD_THRESHOLD,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct SettingBounds {
    rounds: usize,
    rows: u64,
    lazy_build_threshold: f64,
    max_worker_threads: usize,
    max_memory_limit_bytes: usize,
    min_memory_limit_bytes: usize,
}

impl SettingBounds {
    fn from_exec_config(cfg: &ExecutionConfig) -> Self {
        let max_worker_threads = cfg.worker_threads.clamp(1, MAX_WORKER_THREADS);
        let max_memory_limit_bytes = cfg.memory_limit_bytes.max(1);
        let min_memory_limit_bytes = MIN_STATEMENT_MEMORY_LIMIT_BYTES.min(max_memory_limit_bytes);
        Self {
            rounds: cfg.max_recursion_rounds,
            rows: cfg.max_recursion_rows,
            lazy_build_threshold: cfg.recursive_lazy_build_threshold,
            max_worker_threads,
            max_memory_limit_bytes,
            min_memory_limit_bytes,
        }
    }

    fn default_value(self, key: SettingKey) -> SettingValue {
        match key {
            SettingKey::MaxRecursionRounds => SettingValue::MaxRecursionRounds(self.rounds),
            SettingKey::MaxRecursionRows => SettingValue::MaxRecursionRows(self.rows),
            SettingKey::MultiwayJoin => SettingValue::MultiwayJoin(MultiwayJoinMode::Auto),
            SettingKey::RandomSeed => SettingValue::RandomSeed(None),
            SettingKey::RecursiveLazyBuildThreshold => {
                SettingValue::RecursiveLazyBuildThreshold(self.lazy_build_threshold)
            }
            SettingKey::StatementMemoryLimitBytes => {
                SettingValue::StatementMemoryLimitBytes(self.max_memory_limit_bytes)
            }
            SettingKey::WorkerThreads => SettingValue::WorkerThreads(self.max_worker_threads),
        }
    }

    fn validate_value(self, key: SettingKey, raw: &Value) -> Result<SettingValue> {
        match key {
            SettingKey::MaxRecursionRounds => {
                let n = parse_non_negative_u64(key, raw)?;
                if n == 0 {
                    return Err(Error::SqlExec(
                        "invalid value for setting 'max_recursion_rounds': must be >= 1".into(),
                    ));
                }
                let val = usize::try_from(n).map_err(|_| {
                    Error::SqlExec(format!(
                        "invalid value {n} for setting 'max_recursion_rounds': exceeds platform limit"
                    ))
                })?;
                Ok(SettingValue::MaxRecursionRounds(val))
            }
            SettingKey::MaxRecursionRows => {
                let n = parse_non_negative_u64(key, raw)?;
                Ok(SettingValue::MaxRecursionRows(n))
            }
            SettingKey::MultiwayJoin => {
                let mode = match raw {
                    Value::Bool(true) => Some(MultiwayJoinMode::On),
                    Value::Bool(false) => Some(MultiwayJoinMode::Off),
                    Value::VarChar(s) => match s.trim().to_ascii_lowercase().as_str() {
                        "auto" => Some(MultiwayJoinMode::Auto),
                        "on" | "true" => Some(MultiwayJoinMode::On),
                        "off" | "false" => Some(MultiwayJoinMode::Off),
                        _ => None,
                    },
                    _ => None,
                };
                mode.map(SettingValue::MultiwayJoin).ok_or_else(|| {
                    Error::SqlExec(format!(
                        "invalid value {raw:?} for setting 'multiway_join': expected 'auto', 'on' or 'off'"
                    ))
                })
            }
            SettingKey::RandomSeed => {
                if matches!(raw, Value::Null) {
                    return Ok(SettingValue::RandomSeed(None));
                }
                let f = parse_f64_setting(key, raw)?;
                if !f.is_finite() || !(-1.0..=1.0).contains(&f) {
                    return Err(Error::SqlExec(format!(
                        "invalid value {f} for setting 'random_seed': must be finite and in [-1.0, 1.0]"
                    )));
                }
                // Canonicalize -0.0 to 0.0 for deterministic seed behavior.
                let canonical = if f == 0.0 { 0.0 } else { f };
                Ok(SettingValue::RandomSeed(Some(canonical)))
            }
            SettingKey::RecursiveLazyBuildThreshold => {
                let f = parse_f64_setting(key, raw)?;
                if !(0.0..=1.0).contains(&f) {
                    return Err(Error::SqlExec(format!(
                        "invalid value {f} for setting 'recursive_lazy_build_threshold': must be in [0.0, 1.0]"
                    )));
                }
                Ok(SettingValue::RecursiveLazyBuildThreshold(if f == 0.0 {
                    0.0
                } else {
                    f
                }))
            }
            SettingKey::WorkerThreads => {
                let n = parse_non_negative_u64(key, raw)?;
                let val = usize::try_from(n).map_err(|_| {
                    Error::SqlExec(format!(
                        "invalid value {n} for setting 'worker_threads': must be in 1..={}",
                        self.max_worker_threads
                    ))
                })?;
                if val < 1 || val > self.max_worker_threads {
                    return Err(Error::SqlExec(format!(
                        "invalid value {val} for setting 'worker_threads': must be in 1..={}",
                        self.max_worker_threads
                    )));
                }
                Ok(SettingValue::WorkerThreads(val))
            }
            SettingKey::StatementMemoryLimitBytes => {
                let n = parse_non_negative_u64(key, raw)?;
                let val = usize::try_from(n).map_err(|_| {
                    Error::SqlExec(format!(
                        "invalid value {n} for setting 'statement_memory_limit_bytes': must be in {}..={}",
                        self.min_memory_limit_bytes, self.max_memory_limit_bytes
                    ))
                })?;
                if val < self.min_memory_limit_bytes || val > self.max_memory_limit_bytes {
                    return Err(Error::SqlExec(format!(
                        "invalid value {val} for setting 'statement_memory_limit_bytes': must be in {}..={}",
                        self.min_memory_limit_bytes, self.max_memory_limit_bytes
                    )));
                }
                Ok(SettingValue::StatementMemoryLimitBytes(val))
            }
        }
    }
}

/// Validate a literal setting value against `exec_cfg` (used at bind time for constant `SET`).
pub fn validate_setting_value(
    exec_cfg: &ExecutionConfig,
    key: SettingKey,
    raw: &Value,
) -> Result<SettingValue> {
    SettingBounds::from_exec_config(exec_cfg).validate_value(key, raw)
}

fn parse_non_negative_u64(key: SettingKey, raw: &Value) -> Result<u64> {
    match raw {
        Value::Int32(v) if *v >= 0 => Ok(*v as u64),
        Value::Int64(v) if *v >= 0 => Ok(*v as u64),
        Value::UInt64(v) => Ok(*v),
        Value::Int32(v) => Err(Error::SqlExec(format!(
            "invalid value {v} for setting '{}': must be non-negative",
            key.name()
        ))),
        Value::Int64(v) => Err(Error::SqlExec(format!(
            "invalid value {v} for setting '{}': must be non-negative",
            key.name()
        ))),
        Value::VarChar(s) => {
            let trimmed = s.trim();
            trimmed.parse::<u64>().map_err(|_| {
                Error::SqlExec(format!(
                    "invalid integer value '{s}' for setting '{}'",
                    key.name()
                ))
            })
        }
        Value::Null => Err(Error::SqlExec(format!(
            "setting '{}' cannot be NULL",
            key.name()
        ))),
        other => Err(Error::SqlExec(format!(
            "invalid value of type {} for setting '{}': expected integer",
            other.type_name(),
            key.name()
        ))),
    }
}

fn parse_f64_setting(key: SettingKey, raw: &Value) -> Result<f64> {
    match raw {
        Value::Float32(v) => Ok(f64::from(*v)),
        Value::Float64(v) => Ok(*v),
        Value::Int32(v) => Ok(f64::from(*v)),
        Value::Int64(v) => Ok(*v as f64),
        Value::UInt64(v) => Ok(*v as f64),
        Value::VarChar(s) => {
            let trimmed = s.trim();
            trimmed.parse::<f64>().map_err(|_| {
                Error::SqlExec(format!(
                    "invalid numeric value '{s}' for setting '{}'",
                    key.name()
                ))
            })
        }
        other => Err(Error::SqlExec(format!(
            "invalid value of type {} for setting '{}': expected numeric or NULL",
            other.type_name(),
            key.name()
        ))),
    }
}

/// Session-scoped configuration table with transactional `SET LOCAL` override stack.
#[derive(Debug, Clone)]
pub struct SessionSettings {
    bounds: SettingBounds,
    session: HashMap<SettingKey, SettingValue>,
    local_overrides: Option<HashMap<SettingKey, SettingValue>>,
    plan_settings_stamp: u64,
}

impl SessionSettings {
    pub fn new(exec_cfg: &ExecutionConfig) -> Self {
        Self {
            bounds: SettingBounds::from_exec_config(exec_cfg),
            session: HashMap::new(),
            local_overrides: None,
            plan_settings_stamp: 0,
        }
    }

    /// Monotonic stamp bumped whenever a planner-affecting setting changes.
    pub fn plan_settings_stamp(&self) -> u64 {
        self.plan_settings_stamp
    }

    /// Activate the transaction-local override layer on `BEGIN`.
    pub fn enter_txn(&mut self) {
        self.local_overrides = Some(HashMap::new());
    }

    /// Discard all `SET LOCAL` overrides on `COMMIT` or `ROLLBACK`.
    pub fn leave_txn(&mut self) {
        if let Some(local) = self.local_overrides.take()
            && local.keys().any(|k| k.affects_planning())
        {
            self.plan_settings_stamp = self.plan_settings_stamp.wrapping_add(1);
        }
    }

    /// Effective validated value for `key` (checking `LOCAL`, then `SESSION`, then default).
    pub fn get(&self, key: SettingKey) -> SettingValue {
        if let Some(local) = &self.local_overrides
            && let Some(&val) = local.get(&key)
        {
            return val;
        }
        if let Some(&val) = self.session.get(&key) {
            return val;
        }
        self.bounds.default_value(key)
    }

    /// Effective value as a SQL [`Value`] by setting name (backs `SqlSession::setting`).
    pub fn get_by_name(&self, name: &str) -> Result<Value> {
        let key = SettingKey::from_name(name)?;
        Ok(self.get(key).to_sql_value())
    }

    /// Set a session-scoped setting by name (backs `SqlSession::set_setting`).
    pub fn set_by_name(&mut self, name: &str, value: Value) -> Result<()> {
        let key = SettingKey::from_name(name)?;
        self.set(key, &value, false)
    }

    /// Apply `SET [SESSION | LOCAL] key = value`.
    ///
    /// Always validates `raw` against the database bounds, even for `SET LOCAL` outside an
    /// explicit transaction (where `LOCAL` is otherwise a validated no-op matching PostgreSQL).
    pub fn set(&mut self, key: SettingKey, raw: &Value, local: bool) -> Result<()> {
        let parsed = self.bounds.validate_value(key, raw)?;
        if local {
            if let Some(map) = &mut self.local_overrides {
                map.insert(key, parsed);
                if key.affects_planning() {
                    self.plan_settings_stamp = self.plan_settings_stamp.wrapping_add(1);
                }
            }
        } else {
            if let Some(map) = &mut self.local_overrides {
                map.remove(&key);
            }
            self.session.insert(key, parsed);
            if key.affects_planning() {
                self.plan_settings_stamp = self.plan_settings_stamp.wrapping_add(1);
            }
        }
        Ok(())
    }

    /// Apply `SET [SESSION | LOCAL] key = DEFAULT`.
    pub fn set_default(&mut self, key: SettingKey, local: bool) {
        if local {
            if let Some(map) = &mut self.local_overrides {
                map.insert(key, self.bounds.default_value(key));
                if key.affects_planning() {
                    self.plan_settings_stamp = self.plan_settings_stamp.wrapping_add(1);
                }
            }
        } else {
            self.reset(key);
        }
    }

    /// Apply `RESET key`.
    pub fn reset(&mut self, key: SettingKey) {
        let mut changed = self.session.remove(&key).is_some();
        if let Some(map) = &mut self.local_overrides {
            changed |= map.remove(&key).is_some();
        }
        if changed && key.affects_planning() {
            self.plan_settings_stamp = self.plan_settings_stamp.wrapping_add(1);
        }
    }

    /// Apply `RESET ALL`.
    pub fn reset_all(&mut self) {
        let mut changed_plan = self.session.keys().any(|k| k.affects_planning());
        self.session.clear();
        if let Some(map) = &mut self.local_overrides {
            changed_plan |= map.keys().any(|k| k.affects_planning());
            map.clear();
        }
        if changed_plan {
            self.plan_settings_stamp = self.plan_settings_stamp.wrapping_add(1);
        }
    }

    pub fn max_recursion_rounds(&self) -> usize {
        match self.get(SettingKey::MaxRecursionRounds) {
            SettingValue::MaxRecursionRounds(n) => n,
            _ => unreachable!(),
        }
    }

    pub fn max_recursion_rows(&self) -> u64 {
        match self.get(SettingKey::MaxRecursionRows) {
            SettingValue::MaxRecursionRows(n) => n,
            _ => unreachable!(),
        }
    }

    pub fn multiway_join(&self) -> MultiwayJoinMode {
        match self.get(SettingKey::MultiwayJoin) {
            SettingValue::MultiwayJoin(m) => m,
            _ => unreachable!(),
        }
    }

    pub fn random_seed(&self) -> Option<f64> {
        match self.get(SettingKey::RandomSeed) {
            SettingValue::RandomSeed(s) => s,
            _ => unreachable!(),
        }
    }

    pub fn recursive_lazy_build_threshold(&self) -> f64 {
        match self.get(SettingKey::RecursiveLazyBuildThreshold) {
            SettingValue::RecursiveLazyBuildThreshold(f) => f,
            _ => unreachable!(),
        }
    }

    pub fn worker_threads(&self) -> usize {
        match self.get(SettingKey::WorkerThreads) {
            SettingValue::WorkerThreads(n) => n,
            _ => unreachable!(),
        }
    }

    pub fn statement_memory_limit_bytes(&self) -> usize {
        match self.get(SettingKey::StatementMemoryLimitBytes) {
            SettingValue::StatementMemoryLimitBytes(n) => n,
            _ => unreachable!(),
        }
    }

    /// Snapshot execution-time settings for [`crate::exec::pipeline::ExecContext`].
    pub fn exec_settings(&self) -> SessionExecSettings {
        SessionExecSettings {
            max_recursion_rounds: self.max_recursion_rounds(),
            max_recursion_rows: self.max_recursion_rows(),
            random_seed: self.random_seed(),
            recursive_lazy_build_threshold: self.recursive_lazy_build_threshold(),
        }
    }

    /// Effective per-statement [`ExecutionConfig`] (with session `worker_threads` and
    /// `statement_memory_limit_bytes` applied).
    pub fn effective_exec_config(&self, base: &ExecutionConfig) -> ExecutionConfig {
        let mut cfg = base.clone();
        cfg.worker_threads = self.worker_threads();
        cfg.memory_limit_bytes = self.statement_memory_limit_bytes();
        cfg
    }

    /// Effective [`MemoryManager`] for a statement: shares `db_memory` directly when at the
    /// database limit, or wraps it in a parent-backed child budget when tightened.
    pub fn effective_memory_manager(
        &self,
        db_memory: &Arc<MemoryManager>,
        base: &ExecutionConfig,
    ) -> Arc<MemoryManager> {
        let stmt_limit = self.statement_memory_limit_bytes();
        if stmt_limit >= db_memory.limit_bytes() {
            Arc::clone(db_memory)
        } else {
            Arc::new(MemoryManager::child(
                Arc::clone(db_memory),
                stmt_limit,
                base.spill_trigger_ratio,
            ))
        }
    }
}
