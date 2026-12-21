# Phase G4 part 1 audit · recursive CTE groups

## 1. Summary and verdict

**Needs remediation** · 2 Medium, 4 Low. No Critical or High finding.

| ID | Severity | Finding | Location |
| --- | --- | --- | --- |
| F-01 | Medium | Materialized views reject multi-branch recursive CTEs that they used to accept | `src/dbsp/circuit/validate.rs:86`, `src/dbsp/circuit/lower.rs:636`, `src/dbsp/circuit/checkpoint.rs:809` |
| F-02 | Medium | Recursive CTE dependency and CYCLE path walks have no stack guard | `src/sql/binder/query.rs:203`, `src/sql/ir/lower/work.rs:419` |
| F-03 | Low | `RecursiveOutput` reuses checkpoint layout tag 15, which `TableFunc` already uses | `src/dbsp/circuit/checkpoint.rs:871`, `:620` |
| F-04 | Low | R_old is copied in full into a new spool every round | `src/exec/pipeline/recursive.rs:667`, `:781` |
| F-05 | Low | A keyed lookup with many matches emits one-row batches | `src/exec/pipeline/join/keyed.rs:129` |
| F-06 | Low | `StepRunner::new` and `StepRunner::run` both contain the external-spool binding logic | `src/exec/pipeline/plan.rs:1131`, `:1265` |

F-01 is a behaviour regression. F-02 can abort the process on unusual but valid input. F-03 weakens the checkpoint layout check. F-04 to F-06 are performance and maintenance issues. None of the findings shows a wrong query result or lost committed data.

**Scope.** `e25a016..5bd8f2b`: 38 files, +4864 / −1278. Line numbers refer to `5bd8f2b`.

**Method.** A cloud review (ultrareview) produced the six findings. Each was then checked by reading the code at `5bd8f2b`, and for F-01 also the binder at `e25a016`. Nothing was reproduced, no tests were run for this report, and no application code was changed. The cloud review rated F-01 and F-02 "normal" and F-03 to F-06 "nit". The severities here are from the second check. This is not a complete audit: code outside the findings was not checked again.

## 2. Findings

### F-01 · Medium · Materialized views reject multi-branch recursive CTEs that they used to accept

**Trigger.** `CREATE MATERIALIZED VIEW` on a single recursive CTE whose `UNION` chain has more than one anchor branch or more than one step branch, for example:

```sql
CREATE MATERIALIZED VIEW v AS
WITH RECURSIVE r(n) AS (
    SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT n + 1 FROM r WHERE n < 5
) SELECT * FROM r;
```

The same applies to `anchor UNION ALL step1 UNION ALL step2`.

**Cause.** At `e25a016`, `bind_recursive_cte` merged the branches with `union_branches(anchors)` (base `query.rs:284`) and `union_branches(bound_steps)` (base `query.rs:381`), so DBSP always saw one base and one step. The new binder keeps every branch in `BoundRecursiveMember.anchors` / `steps`. Three DBSP sites now reject any member with more than one of either:

- `validate_dbsp_plan`, `src/dbsp/circuit/validate.rs:86`
- circuit lowering, `src/dbsp/circuit/lower.rs:636`
- checkpoint layout, `src/dbsp/circuit/checkpoint.rs:809`

**Effect.** Views that could be created before this commit now fail with `ViewNotIncremental("multi-branch recursive CTEs are not yet supported …")`. Stored view definitions of this shape can fail when they are bound or lowered again. The optimizer's classifier (`src/sql/opt/stats.rs:649`) still marks a single-member group as `DbspCompat::Stateful` whatever its branch count, so the planner and the lowering disagree about whether the view is incremental.

**Fix.** Before DBSP validation and lowering, union each member's anchors into one base and its steps into one step (for example with `UnionAll`), then keep the existing single-branch path. Apply it at all three sites, or once in a shared helper they all call. Alternatively, make `compute_meta` return `BatchOnly` for these shapes so the classifier and the lowering agree, but that keeps the regression.

**Regression test.** In the materialized-view test suite, create both example views, check the initial contents, insert and delete base rows, and check that the view stays equal to a fresh batch evaluation. Reopen the database and check the view again.

### F-02 · Medium · Recursive CTE dependency and CYCLE path walks have no stack guard

**Trigger.**

- `tarjan_scc`: a `WITH RECURSIVE` list with a long reference chain (`c0` → `c1` → `c2` …), for example machine-generated SQL with tens of thousands of CTEs.
- `find_node_path`: a `CYCLE` clause on a recursive step whose plan is very deep.

**Cause.** `strongconnect` (`src/sql/binder/query.rs:203`) calls itself once per unvisited dependency. `find_node_path` (`src/sql/ir/lower/work.rs:419`) calls itself for every child of the step plan, with no visited set. Neither is wrapped in `crate::stack::guarded`, and neither uses its own work stack. `with_syntax_headroom` reserves stack by syntax nesting depth. A flat CTE list is shallow, so no stack is reserved for this recursion. Other code in the same file already uses `crate::stack::guarded` (`query.rs:255`, `:298`).

**Effect.** With enough CTEs, or a deep enough step plan, the thread overflows its stack and the database process aborts. Before this commit, the forward reference returned a normal bind error. Because `find_node_path` has no visited set, a step plan that shares subtrees can also be walked many times over.

**Fix.** Make both walks iterative with an explicit stack, or wrap the recursion in `crate::stack::guarded`. An iterative Tarjan is standard. For `find_node_path`, add a visited set as well.

**Regression test.** Bind a `WITH RECURSIVE` list of several thousand chained CTEs on a thread with a small stack, and check that it returns a result or a clean error without aborting. Do the same for a `CYCLE` query with a deeply nested step.

### F-03 · Low · `RecursiveOutput` reuses checkpoint layout tag 15, which `TableFunc` already uses

**Cause.** In `LayoutEncoder::node`, `RelNode::TableFunc` writes `self.u8(15)` (`src/dbsp/circuit/checkpoint.rs:620`). The new `RelNode::RecursiveOutput` arm also writes `self.u8(15)` (`:871`). Before this commit the tags were unique: 0–12 for Scan through TopK, 13 for `RecursiveCte` (now `RecursiveGroup`), 14 for `RecursiveSelfRef`, 15 for `TableFunc`.

**Effect.** `describe_layout` is compared byte for byte to decide whether saved view state belongs to the circuit. With two node kinds sharing tag 15, only the bytes after the tag tell them apart, which weakens the guarantee that each encoding is canonical and unambiguous. No collision was shown.

**Fix.** Give `RecursiveOutput` an unused tag, such as 16. This changes the checkpoint layout description. Per AGENTS.md, do not keep compatibility: bump the version and note it in `docs/STORAGE_FORMAT.md` if the layout tags are listed there.

**Regression test.** Check that every `RelNode` variant encodes to a distinct tag, for example a unit test that builds one node of each kind and compares the first byte.

### F-04 · Low · R_old is copied in full into a new spool every round

**Trigger.** Non-linear or mutual steps that read R_old or R_new through `MemberOldScan` / `MemberNewScan` (no equi-join index), so `needs_old_spool` / `needs_new_spool` is set.

**Cause.** Each round builds a new `SpoolBuffer` and calls `append_spool_to_spool` to copy all of `old_spools[m]` plus the frontier into it: once for `round_new_spools` (`src/exec/pipeline/recursive.rs:667–668`) and again for `old_spools` (`:781–782`). At `e25a016`, `append_spool_to_spool` was only used to copy the frontier into the output.

**Effect.** Building R_old costs O(rounds × |R|) in total instead of O(|R|). When the spools have spilled, every earlier row is read from disk and written back each round. A 1,000-round traversal rewrites R_old 1,000 times.

**Fix.** Keep R_old append-only, or as a list of per-round spools that `MemberOldScan` / `MemberNewScan` iterate, so each row is stored once.

### F-05 · Low · A keyed lookup with many matches emits one-row batches

**Trigger.** A `KeyedStateLookupJoin` whose target is `MemberOld` or `MemberNew` (`KeyedLookupBacking::MultiOld` / `MultiNew`, built at `src/exec/pipeline/plan.rs:1911–1921`), with keys that match many stored rows, for example a non-linear transitive closure `p1 JOIN p2` probing R_old.

**Cause.** `KeyedLookup` was written for at most one match per key. In `src/exec/pipeline/join/keyed.rs:129–158` the hit callback runs once per matching row. Each time, it projects the whole storage batch (`b.batch.project(projection)`, `:139`), builds a new `JoinStreamEvaluator`, and calls `push_candidate` and then `flush_candidates`.

**Effect.** Each match re-projects a full batch and sends a one-row batch downstream. A round with millions of matches sends millions of one-row batches through the rest of the pipeline.

**Fix.** Collect the candidates for the whole probe batch and flush once, as the hash join does. Project each storage batch once, not once per hit.

### F-06 · Low · `StepRunner::new` and `StepRunner::run` both contain the external-spool binding logic

**Cause.** `StepRunner::new` (`src/exec/pipeline/plan.rs:1131–1144`) and `StepRunner::run` (`:1265–1307`) each map `StepExternalSpool` roles to spool buffers. Both have the same `MemberNewScan` fallback `unwrap_or_else(|| Arc::new(SpoolBuffer::from_frontier(Vec::new())))` (`:1140`, `:1283`). The bindings that `new` makes for slots other than `CapturedOuter` are never read: hoisted stages only read `CapturedOuter` spools, and `run` rebinds every other slot before each round.

**Effect.** If a later change to one role's binding is made in only one of the two places, hoisted-stage construction and per-round execution will see different inputs. Each `StepRunner::new` (per variant, and again on every template switch) also allocates empty `SpoolBuffer`s that `run` replaces immediately.

**Fix.** Move the mapping into one helper, such as `bind_external(ext, frontiers, old_spools, round_new_spools, captured)`. In `new`, bind only `CapturedOuter` slots and leave the rest as placeholders.

## 3. Recommended order

1. F-01 and F-02: fix with regression tests. F-01 should include a check after reopening the database.
2. F-03: fix together with the version bump.
3. F-04 to F-06: follow-up performance and cleanup work. They are not blocking.
