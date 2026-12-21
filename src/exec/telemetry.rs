//! Execution observability (ENG-10): opt-in `EXPLAIN ANALYZE` telemetry and live recursion
//! progress.
//!
//! [`AnalyzeTelemetry`] is attached to a statement's [`AtomicExecutionStats`] only for
//! `EXPLAIN ANALYZE`, so ordinary statements pay one `Option` check per pipeline stage.
//! [`ExecutionProgress`] is always present: the recursion driver updates a few atomics once
//! per round, which another thread can read through a [`crate::CancelToken`] or a
//! [`crate::SqlBatchStream`].
//!
//! [`AtomicExecutionStats`]: super::AtomicExecutionStats

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

/// Upper bounds of the log-scale frontier histogram buckets reported by `EXPLAIN ANALYZE`:
/// `1`, `2..=8`, `9..=64`, `65..=512`, `513..=4096`, and `> 4096` rows.
pub const FRONTIER_HISTOGRAM_BOUNDS: [u64; 5] = [1, 8, 64, 512, 4096];

/// Snapshot of the recursion a statement is currently evaluating (or last evaluated).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RecursionProgress {
    /// Members of the recursive group, joined with `,` for mutual recursion.
    pub cte_name: String,
    /// Step rounds evaluated so far. The anchor is round 0 and is not counted.
    pub rounds_completed: usize,
    /// Rows in the frontier the next step round reads (all members together).
    pub current_frontier_rows: u64,
    /// Frontier rows produced so far, anchor included.
    pub cumulative_rows: u64,
}

/// Lock-free recursion progress shared between a running statement and its observers.
#[derive(Debug, Default)]
pub struct ExecutionProgress {
    cte_name: Mutex<String>,
    /// Incremented on every update. Zero means no recursion has started.
    updates: AtomicU64,
    rounds_completed: AtomicU64,
    current_frontier_rows: AtomicU64,
    cumulative_rows: AtomicU64,
}

impl ExecutionProgress {
    /// The latest progress, or `None` before the statement starts any recursion.
    pub fn recursion(&self) -> Option<RecursionProgress> {
        if self.updates.load(Ordering::Acquire) == 0 {
            return None;
        }
        Some(RecursionProgress {
            cte_name: self.cte_name.lock().unwrap().clone(),
            rounds_completed: self.rounds_completed.load(Ordering::Relaxed) as usize,
            current_frontier_rows: self.current_frontier_rows.load(Ordering::Relaxed),
            cumulative_rows: self.cumulative_rows.load(Ordering::Relaxed),
        })
    }

    /// Forget any earlier statement's progress.
    pub(crate) fn reset(&self) {
        self.updates.store(0, Ordering::Release);
        self.rounds_completed.store(0, Ordering::Relaxed);
        self.current_frontier_rows.store(0, Ordering::Relaxed);
        self.cumulative_rows.store(0, Ordering::Relaxed);
        self.cte_name.lock().unwrap().clear();
    }

    /// Start reporting a recursive group.
    pub(crate) fn begin(&self, cte_name: &str) {
        let mut name = self.cte_name.lock().unwrap();
        name.clear();
        name.push_str(cte_name);
        drop(name);
        self.rounds_completed.store(0, Ordering::Relaxed);
        self.current_frontier_rows.store(0, Ordering::Relaxed);
        self.cumulative_rows.store(0, Ordering::Relaxed);
    }

    /// Publish one round boundary: `round` step rounds are done and the next frontier holds
    /// `frontier_rows` rows.
    pub(crate) fn round(&self, round: usize, frontier_rows: u64) {
        self.rounds_completed.store(round as u64, Ordering::Relaxed);
        self.current_frontier_rows
            .store(frontier_rows, Ordering::Relaxed);
        self.cumulative_rows
            .fetch_add(frontier_rows, Ordering::Relaxed);
        self.updates.fetch_add(1, Ordering::Release);
    }
}

/// Why a recursive evaluation stopped. Limits end the statement with an error instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecursionTermination {
    /// `UNION` or `USING KEY`: a round produced no new or changed rows.
    Fixpoint,
    /// `UNION ALL` or `USING KEY ... KEEP UNCHANGED`: a round produced no rows.
    EmptyFrontier,
    /// `UNION ALL`: the rows returned so far satisfy the `LIMIT` of the only reader.
    RowLimit,
}

impl std::fmt::Display for RecursionTermination {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Fixpoint => "fixpoint",
            Self::EmptyFrontier => "empty frontier",
            Self::RowLimit => "row limit",
        })
    }
}

/// Per-round statistics of one recursive group stage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecursiveTelemetry {
    /// Step rounds evaluated, including the last one, which produced nothing new.
    pub rounds: u64,
    pub termination: RecursionTermination,
    /// Hoisted loop-invariant breakers built (ENG-1). Independent of `rounds`.
    pub invariant_builds: u64,
    /// Adaptive step rounds that probed a base-table index (ENG-4).
    pub inlj_rounds: u64,
    /// Adaptive step rounds that probed the lazily built hash table (ENG-4).
    pub hash_rounds: u64,
    /// First step round that ran with the hash table, when an adaptive variant switched.
    pub switch_round: Option<u64>,
    /// Frontier rows per round, the anchor first. Empty frontiers are not listed.
    pub first_frontier: u64,
    pub last_frontier: u64,
    pub max_frontier: u64,
    pub total_rows: u64,
    /// Round counts by frontier size; see [`FRONTIER_HISTOGRAM_BOUNDS`].
    pub histogram: [u64; 6],
}

impl RecursiveTelemetry {
    pub(crate) fn new(termination: RecursionTermination) -> Self {
        Self {
            rounds: 0,
            termination,
            invariant_builds: 0,
            inlj_rounds: 0,
            hash_rounds: 0,
            switch_round: None,
            first_frontier: 0,
            last_frontier: 0,
            max_frontier: 0,
            total_rows: 0,
            histogram: [0; 6],
        }
    }

    /// Record a nonempty frontier of `rows` rows.
    pub(crate) fn frontier(&mut self, round: usize, rows: u64) {
        if round == 0 {
            self.first_frontier = rows;
        }
        self.last_frontier = rows;
        self.max_frontier = self.max_frontier.max(rows);
        self.total_rows = self.total_rows.saturating_add(rows);
        let bucket = FRONTIER_HISTOGRAM_BOUNDS
            .iter()
            .position(|&b| rows <= b)
            .unwrap_or(FRONTIER_HISTOGRAM_BOUNDS.len());
        self.histogram[bucket] += 1;
    }

    pub(crate) fn render(&self, pad: &str) -> String {
        let mut out = format!(
            "{pad}Recursion: rounds={}, termination={}, invariant_builds={}, frontier first={} last={} max={} total={}",
            self.rounds,
            self.termination,
            self.invariant_builds,
            self.first_frontier,
            self.last_frontier,
            self.max_frontier,
            self.total_rows,
        );
        let labels = ["1", "2-8", "9-64", "65-512", "513-4096", ">4096"];
        let hist: Vec<String> = labels
            .iter()
            .zip(self.histogram)
            .filter(|(_, n)| *n > 0)
            .map(|(l, n)| format!("{l}:{n}"))
            .collect();
        out.push_str(&format!(", histogram=[{}]", hist.join(" ")));
        if self.inlj_rounds + self.hash_rounds > 0 {
            out.push_str(&format!(
                "\n{pad}Adaptive: index_rounds={}, hash_rounds={}",
                self.inlj_rounds, self.hash_rounds
            ));
            if let Some(r) = self.switch_round {
                out.push_str(&format!(", switch_round={r}"));
            }
        }
        out
    }
}

/// Measurements of one pipeline stage.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StageTelemetry {
    /// Rows that reached the stage's sink (logical rows, with bag weights expanded).
    pub rows: u64,
    pub wall_time_ns: u64,
    pub spill_bytes: u64,
    /// The statement's peak tracked memory while the stage ran.
    pub peak_memory_bytes: u64,
    pub recursive: Option<RecursiveTelemetry>,
}

impl StageTelemetry {
    pub(crate) fn render_actuals(&self) -> String {
        format!(
            "(actual rows={}, time={:.3} ms, spill={} B, peak_mem={} B)",
            self.rows,
            self.wall_time_ns as f64 / 1e6,
            self.spill_bytes,
            self.peak_memory_bytes
        )
    }
}

/// Key of a stage inside the top-level pipeline plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum StageKey {
    Upstream(usize),
    Final,
}

/// Per-stage measurements collected by `EXPLAIN ANALYZE`.
#[derive(Debug, Default)]
pub struct AnalyzeTelemetry {
    stages: Mutex<BTreeMap<StageKey, StageTelemetry>>,
}

impl AnalyzeTelemetry {
    pub(crate) fn record(&self, key: StageKey, stage: StageTelemetry) {
        self.stages.lock().unwrap().insert(key, stage);
    }

    pub fn stage(&self, key: StageKey) -> Option<StageTelemetry> {
        self.stages.lock().unwrap().get(&key).cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frontier_histogram_buckets_follow_log_scale_bounds() {
        let mut t = RecursiveTelemetry::new(RecursionTermination::Fixpoint);
        for (round, rows) in [1u64, 2, 8, 9, 64, 65, 512, 513, 4096, 4097]
            .into_iter()
            .enumerate()
        {
            t.frontier(round, rows);
        }
        assert_eq!(t.histogram, [1, 2, 2, 2, 2, 1]);
        assert_eq!((t.first_frontier, t.last_frontier), (1, 4097));
        assert_eq!(t.max_frontier, 4097);
        assert!(
            t.render("")
                .contains("histogram=[1:1 2-8:2 9-64:2 65-512:2 513-4096:2 >4096:1]")
        );
    }

    #[test]
    fn progress_reports_none_until_a_round_is_published() {
        let p = ExecutionProgress::default();
        assert_eq!(p.recursion(), None);
        p.begin("tc");
        p.round(0, 3);
        p.round(1, 5);
        assert_eq!(
            p.recursion(),
            Some(RecursionProgress {
                cte_name: "tc".into(),
                rounds_completed: 1,
                current_frontier_rows: 5,
                cumulative_rows: 8,
            })
        );
        p.reset();
        assert_eq!(p.recursion(), None);
    }
}
