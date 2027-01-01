//! The persistent shape of a circuit: which spines it has, what each one holds, and a byte
//! description of the plan that gives their contents a meaning.
//!
//! A saved circuit is only valid for a circuit that computes the same thing in the same way, so
//! [`DbspCircuit::describe_layout`] covers everything that decides how a spine is keyed or what
//! its rows stand for. Two descriptions are compared byte for byte. They hold no estimate,
//! registration ID or process-local number, and spell every enum as an explicit tag, so a
//! rebuild of the same definition yields the same bytes.

use super::*;
use crate::dbsp::ops::{SlotRole, StateSlots};
use crate::exec::batch::arrow_type_to_fdb;
use crate::exec::spill::{BloomKeyExtractor, RunFileReader, SortKeyDir, SpineCapture};
use crate::sql::binder::{AggKind, WindowFrameSpec, WindowFuncKind};
use crate::sql::expr::{BinaryOp, ScalarFunc, UnaryOp};
use crate::sql::ir::OrderKey;
use crate::types::encode_str;

/// Raise when an operator changes what it keeps in its spines while the plan stays the same.
const CIRCUIT_STATE_VERSION: u32 = 1;

/// Address of one spine: the operator's position in topological order, the role of the spine in
/// it, and the aggregate it serves. The output spine sits one past the last operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[doc(hidden)]
pub struct SlotId {
    pub op: u32,
    pub role: SlotRole,
    pub agg: Option<u32>,
}

impl std::fmt::Display for SlotId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "operator {} {:?}", self.op, self.role)?;
        match self.agg {
            Some(agg) => write!(f, " of aggregate {agg}"),
            None => Ok(()),
        }
    }
}

impl CircuitOp {
    fn state(&self) -> Option<&dyn StateSlots> {
        match self {
            CircuitOp::Distinct { op, .. } => Some(op),
            CircuitOp::BilinearJoin { op, .. } => Some(&**op),
            CircuitOp::OuterJoin { op, .. } => Some(&**op),
            CircuitOp::SemiJoin { op, .. } => Some(&**op),
            CircuitOp::GroupBy { op, .. } => Some(op),
            CircuitOp::Window { op, .. } => Some(op),
            CircuitOp::TopK { op, .. } => Some(op),
            CircuitOp::FixedPoint { op, .. } => Some(op),
            CircuitOp::Scan { .. }
            | CircuitOp::ViewScan { .. }
            | CircuitOp::Values { .. }
            | CircuitOp::RecursiveOutput { .. }
            | CircuitOp::TableFunc { .. }
            | CircuitOp::Empty { .. }
            | CircuitOp::Filter { .. }
            | CircuitOp::Project { .. }
            | CircuitOp::UnionAll { .. }
            | CircuitOp::Negate { .. } => None,
        }
    }

    fn state_mut(&mut self) -> Option<&mut dyn StateSlots> {
        match self {
            CircuitOp::Distinct { op, .. } => Some(op),
            CircuitOp::BilinearJoin { op, .. } => Some(&mut **op),
            CircuitOp::OuterJoin { op, .. } => Some(&mut **op),
            CircuitOp::SemiJoin { op, .. } => Some(&mut **op),
            CircuitOp::GroupBy { op, .. } => Some(op),
            CircuitOp::Window { op, .. } => Some(op),
            CircuitOp::TopK { op, .. } => Some(op),
            CircuitOp::FixedPoint { op, .. } => Some(op),
            CircuitOp::Scan { .. }
            | CircuitOp::ViewScan { .. }
            | CircuitOp::Values { .. }
            | CircuitOp::RecursiveOutput { .. }
            | CircuitOp::TableFunc { .. }
            | CircuitOp::Empty { .. }
            | CircuitOp::Filter { .. }
            | CircuitOp::Project { .. }
            | CircuitOp::UnionAll { .. }
            | CircuitOp::Negate { .. } => None,
        }
    }
}

impl DbspCircuit {
    /// Every spine of this circuit in address order, the output spine last, if there is one.
    #[doc(hidden)]
    pub fn slots(&self) -> Vec<(SlotId, &ColumnarSpine)> {
        let mut out = Vec::new();
        for (op, node) in (0u32..).zip(&self.ops) {
            if let Some(state) = node.state() {
                out.extend(
                    state
                        .slots()
                        .into_iter()
                        .map(|(role, agg, spine)| (SlotId { op, role, agg }, spine)),
                );
            }
        }
        if let Some(spine) = &self.output_spine {
            out.push((self.output_slot(), spine));
        }
        out
    }

    fn output_slot(&self) -> SlotId {
        SlotId {
            op: self.ops.len() as u32,
            role: SlotRole::Output,
            agg: None,
        }
    }

    /// Immutable contents of every slot, all at the circuit's current cut.
    #[doc(hidden)]
    pub fn capture_slots(&self) -> Result<Vec<(SlotId, SpineCapture)>> {
        if !self.bootstrapped {
            return Err(Error::InvalidSchema(
                "cannot checkpoint a DBSP circuit that was never seeded".into(),
            ));
        }
        Ok(self
            .slots()
            .into_iter()
            .map(|(id, spine)| {
                let mut c=spine.capture();
                c.partial=matches!(self.ops.get(id.op as usize),Some(CircuitOp::TopK{op,..}) if op.partial());
                (id,c)
            })
            .collect())
    }

    /// Activate a freshly lowered circuit from saved runs instead of a snapshot scan.
    ///
    /// `runs` holds at most one run per slot; a slot without one was empty. Every run is checked
    /// against its slot before any is installed, so an error leaves the circuit unseeded.
    #[doc(hidden)]
    pub fn restore_slots(&mut self, runs: HashMap<SlotId, Arc<RunFileReader>>) -> Result<()> {
        self.restore_prefixes(runs, &Default::default())
    }

    #[doc(hidden)]
    pub fn restore_prefixes(
        &mut self,
        mut runs: HashMap<SlotId, Arc<RunFileReader>>,
        partial: &std::collections::HashSet<SlotId>,
    ) -> Result<()> {
        if self.bootstrapped {
            return Err(Error::InvalidSchema(
                "DBSP circuit already bootstrapped".into(),
            ));
        }
        let mut known = 0;
        for (id, spine) in self.slots() {
            if let Some(run) = runs.get(&id) {
                known += 1;
                if let Some(reason) = spine.restored_run_mismatch(run) {
                    return Err(crate::exec::spill::spill_corrupt(
                        run.path(),
                        format!("cannot restore {id}: {reason}"),
                    ));
                }
            }
        }
        if known != runs.len() {
            return Err(Error::InvalidSchema(
                "saved state has a slot that the circuit does not".into(),
            ));
        }
        let paths: HashMap<SlotId, _> = (runs.iter())
            .map(|(&id, run)| (id, run.path().to_path_buf()))
            .collect();
        let output = self.output_slot();
        for (op, node) in (0u32..).zip(&mut self.ops) {
            if let Some(state) = node.state_mut() {
                for (role, agg, spine) in state.slots_mut() {
                    if let Some(run) = runs.remove(&SlotId { op, role, agg }) {
                        spine.install_restored_run(run)?;
                    }
                }
            }
        }
        if let Some(spine) = &mut self.output_spine
            && let Some(run) = runs.remove(&output)
        {
            spine.install_restored_run(run)?;
        }
        for (i, node) in self.ops.iter_mut().enumerate() {
            if let CircuitOp::TopK { op, .. } = node {
                let id = SlotId {
                    op: i as u32,
                    role: SlotRole::TopK,
                    agg: None,
                };
                op.restore_boundary(partial.contains(&id), &self.factory)
                    .map_err(|error| match (error, paths.get(&id)) {
                        // The file can be read, but its rows cannot be right.
                        (Error::InvalidSchema(reason), Some(path)) => {
                            crate::exec::spill::spill_corrupt(path, reason)
                        }
                        (error, _) => error,
                    })?;
            }
        }
        self.finish_bootstrap();
        Ok(())
    }

    /// Describe what the state of this circuit, lowered from `graph`, means. See the module
    /// documentation.
    #[doc(hidden)]
    pub fn describe_layout(&self, graph: &PlanGraph) -> Result<Vec<u8>> {
        let mut enc = LayoutEncoder {
            graph,
            out: Vec::new(),
            cols: HashMap::new(),
            nodes: HashMap::new(),
            cte_owners: HashMap::new(),
        };
        enc.u32(CIRCUIT_STATE_VERSION);
        let order = graph.topological_order()?;
        if self.logical_op_map.len() != order.len() {
            return Err(Error::InvalidSchema(
                "circuit does not match the plan it was lowered from".into(),
            ));
        }
        enc.len(order.len());
        for (i, &id) in order.iter().enumerate() {
            let &loc = self.logical_op_map.get(&id).ok_or_else(|| {
                Error::InvalidSchema("circuit does not match the plan it was lowered from".into())
            })?;
            enc.location(loc);
            enc.node(graph.node(id), loc, &self.ops)?;
            enc.nodes.insert(id, i as u32);
        }
        enc.len(graph.output_cols.len());
        for &col in &graph.output_cols {
            enc.col(col);
        }
        let slots = self.slots();
        enc.len(slots.len());
        for (id, spine) in slots {
            enc.slot(id, spine)?;
        }
        Ok(enc.out)
    }
}

struct LayoutEncoder<'a> {
    graph: &'a PlanGraph,
    out: Vec<u8>,
    /// Columns, nodes and recursive CTE owners by order of first appearance.
    cols: HashMap<ColId, u32>,
    nodes: HashMap<NodeId, u32>,
    cte_owners: HashMap<CteId, u32>,
}

/// The byte that opens a node's layout. Each kind has its own, so the bytes after it are read
/// for one kind only. `None` for a node that has no layout.
fn node_tag(node: &RelNode) -> Option<u8> {
    Some(match node {
        RelNode::Scan { .. } => 0,
        RelNode::ViewScan { .. } => 1,
        RelNode::Values { .. } => 2,
        RelNode::Empty { .. } => 3,
        RelNode::Filter { .. } => 4,
        RelNode::Project { .. } => 5,
        RelNode::UnionAll { .. } => 6,
        RelNode::Negate { .. } => 7,
        RelNode::Join { .. } => 8,
        RelNode::Aggregate { .. } => 9,
        RelNode::Distinct { .. } => 10,
        RelNode::Window { .. } => 11,
        RelNode::TopK { .. } => 12,
        RelNode::RecursiveGroup { .. } => 13,
        RelNode::RecursiveSelfRef { .. } => 14,
        RelNode::TableFunc { .. } => 15,
        RelNode::RecursiveOutput { .. } => 16,
        RelNode::Boundary { .. } => 17,
        RelNode::Apply { .. } | RelNode::MultiwayJoin { .. } => return None,
    })
}

impl LayoutEncoder<'_> {
    fn u8(&mut self, v: u8) {
        self.out.push(v);
    }

    fn u32(&mut self, v: u32) {
        self.out.extend_from_slice(&v.to_le_bytes());
    }

    fn u64(&mut self, v: u64) {
        self.out.extend_from_slice(&v.to_le_bytes());
    }

    fn i64(&mut self, v: i64) {
        self.out.extend_from_slice(&v.to_le_bytes());
    }

    fn len(&mut self, n: usize) {
        self.u64(n as u64);
    }

    fn bool(&mut self, v: bool) {
        self.u8(u8::from(v));
    }

    fn ty(&mut self, ty: DataType) {
        ty.encode(&mut self.out);
    }

    fn input(&mut self, id: NodeId) {
        // Inputs precede their consumers in topological order.
        let ordinal = self.nodes[&id];
        self.u32(ordinal);
    }

    fn cte_owner(&mut self, id: CteId) {
        let next = self.cte_owners.len() as u32;
        let ordinal = *self.cte_owners.entry(id).or_insert(next);
        self.u32(ordinal);
    }

    fn location(&mut self, loc: LogicalOpLocation) {
        match loc {
            LogicalOpLocation::Outer(sid) => {
                self.u8(0);
                self.u32(sid.0 as u32);
            }
            LogicalOpLocation::InnerSelfLeaf { owner } => {
                self.u8(1);
                self.u32(owner.0 as u32);
            }
            LogicalOpLocation::InnerStep { owner, inner_idx } => {
                self.u8(2);
                self.u32(owner.0 as u32);
                self.u32(inner_idx);
            }
        }
    }

    fn join_kind(&mut self, kind: JoinKind) {
        self.u8(match kind {
            JoinKind::Inner => 0,
            JoinKind::Left => 1,
            JoinKind::Semi => 2,
            JoinKind::Anti => 3,
            JoinKind::Cross => 4,
            JoinKind::Single => 5,
            JoinKind::Mark { is_in: false } => 6,
            JoinKind::Mark { is_in: true } => 7,
            JoinKind::Asof => 8,
            JoinKind::Full => 9,
        });
    }

    fn col(&mut self, id: ColId) {
        let next = self.cols.len() as u32;
        let ordinal = *self.cols.entry(id).or_insert(next);
        self.u32(ordinal);
        if ordinal == next {
            let ty = self.graph.col_info(id).data_type;
            self.ty(ty);
        }
    }

    fn cols(&mut self, ids: &[ColId]) {
        self.len(ids.len());
        for &id in ids {
            self.col(id);
        }
    }

    fn exprs(&mut self, exprs: &[MirExpr]) {
        self.len(exprs.len());
        for e in exprs {
            self.expr(e);
        }
    }

    fn opt_expr(&mut self, e: Option<&MirExpr>) {
        self.bool(e.is_some());
        if let Some(e) = e {
            self.expr(e);
        }
    }

    fn order(&mut self, keys: &[OrderKey]) {
        self.len(keys.len());
        for k in keys {
            self.expr(&k.expr);
            self.bool(k.asc);
            self.bool(k.nulls_first);
        }
    }

    fn binary_op_tag(op: BinaryOp) -> u8 {
        match op {
            BinaryOp::Add => 0,
            BinaryOp::Sub => 1,
            BinaryOp::Mul => 2,
            BinaryOp::Div => 3,
            BinaryOp::Mod => 4,
            BinaryOp::Eq => 5,
            BinaryOp::Ne => 6,
            BinaryOp::Lt => 7,
            BinaryOp::Le => 8,
            BinaryOp::Gt => 9,
            BinaryOp::Ge => 10,
            BinaryOp::IsDistinctFrom => 11,
            BinaryOp::IsNotDistinctFrom => 12,
            BinaryOp::And => 13,
            BinaryOp::Or => 14,
            BinaryOp::Concat => 15,
            BinaryOp::TsAdd => 16,
            BinaryOp::TsSub => 17,
            BinaryOp::TsDiff => 18,
            BinaryOp::BitwiseAnd => 19,
            BinaryOp::BitwiseOr => 20,
            BinaryOp::BitwiseXor => 21,
            BinaryOp::ShiftLeft => 22,
            BinaryOp::ShiftRight => 23,
        }
    }

    fn expr(&mut self, e: &MirExpr) {
        crate::stack::guarded(|| self.expr_node(e));
    }

    fn expr_node(&mut self, e: &MirExpr) {
        match e {
            MirExpr::Col(c) => {
                self.u8(0);
                self.col(*c);
            }
            MirExpr::Param { index, .. } => {
                self.u8(1);
                self.len(*index);
            }
            MirExpr::Literal(v) => {
                self.u8(2);
                // Floats are encoded by their bits, so -0.0 and NaN payloads stay distinct.
                v.encode(&mut self.out);
            }
            MirExpr::Duration(us) => {
                self.u8(13);
                self.i64(*us);
            }
            MirExpr::Unary { op, expr } => {
                self.u8(3);
                self.u8(match op {
                    UnaryOp::Neg => 0,
                    UnaryOp::Pos => 1,
                    UnaryOp::Not => 2,
                    UnaryOp::BitwiseNot => 3,
                });
                self.expr(expr);
            }
            MirExpr::Binary { left, op, right } => {
                self.u8(4);
                self.u8(Self::binary_op_tag(*op));
                self.expr(left);
                self.expr(right);
            }
            MirExpr::IsNull(e) => {
                self.u8(5);
                self.expr(e);
            }
            MirExpr::IsNotNull(e) => {
                self.u8(6);
                self.expr(e);
            }
            MirExpr::Between {
                expr,
                low,
                high,
                negated,
            } => {
                self.u8(7);
                self.bool(*negated);
                self.expr(expr);
                self.expr(low);
                self.expr(high);
            }
            MirExpr::InList {
                expr,
                list,
                negated,
            } => {
                self.u8(8);
                self.bool(*negated);
                self.expr(expr);
                self.exprs(list);
            }
            MirExpr::Like {
                expr,
                pattern,
                negated,
                case_insensitive,
            } => {
                self.u8(9);
                self.bool(*negated);
                self.bool(*case_insensitive);
                self.expr(expr);
                self.expr(pattern);
            }
            MirExpr::Case {
                operand,
                when_then,
                else_expr,
            } => {
                self.u8(10);
                self.opt_expr(operand.as_deref());
                self.len(when_then.len());
                for (w, t) in when_then {
                    self.expr(w);
                    self.expr(t);
                }
                self.opt_expr(else_expr.as_deref());
            }
            MirExpr::Cast { expr, target } => {
                self.u8(11);
                self.ty(*target);
                self.expr(expr);
            }
            MirExpr::Udf { func, args } => {
                self.u8(14);
                self.u64(func.0.id.0);
                self.exprs(args);
            }
            MirExpr::ScalarFunc { func, args } => {
                self.u8(12);
                match func {
                    ScalarFunc::Lower => self.u8(0),
                    ScalarFunc::Upper => self.u8(1),
                    ScalarFunc::Length => self.u8(2),
                    ScalarFunc::Substring => self.u8(3),
                    ScalarFunc::Trim => self.u8(4),
                    ScalarFunc::Concat => self.u8(5),
                    ScalarFunc::Coalesce => self.u8(6),
                    ScalarFunc::NullIf => self.u8(7),
                    ScalarFunc::Abs => self.u8(8),
                    ScalarFunc::Power => self.u8(9),
                    ScalarFunc::Sqrt => self.u8(10),
                    ScalarFunc::Cbrt => self.u8(11),
                    ScalarFunc::Exp => self.u8(12),
                    ScalarFunc::Ln => self.u8(13),
                    ScalarFunc::Log10 => self.u8(14),
                    ScalarFunc::Log2 => self.u8(15),
                    ScalarFunc::LogBase => self.u8(16),
                    ScalarFunc::Floor => self.u8(17),
                    ScalarFunc::Ceil => self.u8(18),
                    ScalarFunc::Round => self.u8(19),
                    ScalarFunc::Trunc => self.u8(20),
                    ScalarFunc::Sign => self.u8(21),
                    ScalarFunc::Mod => self.u8(22),
                    ScalarFunc::Pi => self.u8(23),
                    ScalarFunc::Degrees => self.u8(24),
                    ScalarFunc::Radians => self.u8(25),
                    ScalarFunc::Greatest => self.u8(26),
                    ScalarFunc::Least => self.u8(27),
                    ScalarFunc::MakeArray(dt) => {
                        self.u8(28);
                        self.ty(*dt);
                    }
                    ScalarFunc::ArrayCat => self.u8(29),
                    ScalarFunc::ArrayAppend => self.u8(30),
                    ScalarFunc::ArrayPrepend => self.u8(31),
                    ScalarFunc::ArrayIndex => self.u8(32),
                    ScalarFunc::ArraySlice => self.u8(33),
                    ScalarFunc::Cardinality => self.u8(34),
                    ScalarFunc::ArrayLength => self.u8(35),
                    ScalarFunc::ArrayPosition => self.u8(36),
                    ScalarFunc::ArrayContains => self.u8(37),
                    ScalarFunc::ArrayContainsAll => self.u8(38),
                    ScalarFunc::ArrayContainedBy => self.u8(39),
                    ScalarFunc::ArrayOverlap => self.u8(40),
                    ScalarFunc::ArrayAny(op) => {
                        self.u8(41);
                        self.u8(Self::binary_op_tag(*op));
                    }
                    ScalarFunc::ArrayAll(op) => {
                        self.u8(42);
                        self.u8(Self::binary_op_tag(*op));
                    }
                    ScalarFunc::Hash64 => self.u8(43),
                    ScalarFunc::Random => self.u8(44),
                    ScalarFunc::SetSeed => self.u8(45),
                    ScalarFunc::BitCount => self.u8(46),
                    ScalarFunc::ArrayDistinct => self.u8(47),
                    ScalarFunc::ArraySort => self.u8(48),
                    ScalarFunc::Ntile => self.u8(49),
                    ScalarFunc::RowKey => self.u8(50),
                    ScalarFunc::RowText => self.u8(51),
                }
                self.exprs(args);
            }
        }
    }

    fn frame(&mut self, frame: &WindowFrameSpec) {
        self.u8(match frame.units {
            WindowFrameUnits::Rows => 0,
            WindowFrameUnits::Range => 1,
            WindowFrameUnits::RangeMicros => 2,
        });
        for bound in [frame.start, frame.end] {
            let (tag, n) = match bound {
                WindowFrameBoundSpec::UnboundedPreceding => (0, 0),
                WindowFrameBoundSpec::Preceding(n) => (1, n),
                WindowFrameBoundSpec::CurrentRow => (2, 0),
                WindowFrameBoundSpec::Following(n) => (3, n),
                WindowFrameBoundSpec::UnboundedFollowing => (4, 0),
            };
            self.u8(tag);
            self.u64(n);
        }
    }

    fn node(&mut self, node: &RelNode, loc: LogicalOpLocation, ops: &[CircuitOp]) -> Result<()> {
        if let Some(tag) = node_tag(node) {
            self.u8(tag);
        }
        match node {
            RelNode::Scan {
                table_id,
                cols,
                pushed_filters,
                ..
            } => {
                self.u32(table_id.0);
                self.len(cols.len());
                for &(source, col) in cols {
                    match source {
                        TableColRef::User(i) => {
                            self.u8(0);
                            self.len(i);
                        }
                        TableColRef::RowId => self.u8(1),
                    }
                    self.col(col);
                }
                self.exprs(pushed_filters);
            }
            RelNode::ViewScan { cols, .. } => {
                let LogicalOpLocation::Outer(sid) = loc else {
                    return Err(Error::InvalidSchema(
                        "circuit does not match the plan it was lowered from".into(),
                    ));
                };
                let Some(CircuitOp::ViewScan { view_id, .. }) = ops.get(sid.0) else {
                    return Err(Error::InvalidSchema(
                        "circuit does not match the plan it was lowered from".into(),
                    ));
                };
                self.u32(view_id.0);
                self.len(cols.len());
                for &(source, col) in cols {
                    self.len(source);
                    self.col(col);
                }
            }
            RelNode::Values { cols, rows } => {
                self.cols(cols);
                self.len(rows.len());
                for row in rows {
                    self.exprs(row);
                }
            }
            RelNode::Empty { cols } => {
                self.cols(cols);
            }
            RelNode::TableFunc {
                input,
                kind,
                args,
                output_cols,
            } => {
                self.u8(u8::from(input.is_some()));
                if let Some(inp) = input {
                    self.input(*inp);
                }
                match kind {
                    crate::sql::binder::TableFuncKind::GenerateSeries {
                        elem_type,
                        with_ordinality,
                    } => {
                        self.u8(0);
                        self.ty(*elem_type);
                        self.bool(*with_ordinality);
                    }
                    crate::sql::binder::TableFuncKind::Unnest { with_ordinality } => {
                        self.u8(1);
                        self.bool(*with_ordinality);
                    }
                }
                self.exprs(args);
                self.cols(output_cols);
            }
            RelNode::Filter { input, predicates } => {
                self.input(*input);
                self.exprs(predicates);
            }
            RelNode::Project { input, exprs } => {
                self.input(*input);
                self.len(exprs.len());
                for (col, e) in exprs {
                    self.expr(e);
                    self.col(*col);
                }
            }
            RelNode::UnionAll {
                inputs,
                output_cols,
            } => {
                self.len(inputs.len());
                for &id in inputs {
                    self.input(id);
                }
                self.cols(output_cols);
            }
            RelNode::Negate { input } | RelNode::Boundary { input } => {
                self.input(*input);
            }
            RelNode::Join {
                left,
                right,
                kind,
                mark_col,
                eq_keys,
                residual,
                range_pred,
                // Circuits have none.
                method: _,
            } => {
                self.input(*left);
                self.input(*right);
                self.join_kind(*kind);
                self.bool(mark_col.is_some());
                if let Some(col) = mark_col {
                    self.col(*col);
                }
                self.len(eq_keys.len());
                for k in eq_keys {
                    self.expr(&k.left);
                    self.expr(&k.right);
                    self.bool(k.null_safe);
                }
                self.exprs(residual);
                self.bool(range_pred.is_some());
                if let Some(rp) = range_pred {
                    self.expr(&rp.left_ts);
                    self.expr(&rp.right_ts);
                    match &rp.mode {
                        crate::sql::ir::RangeJoinMode::Band {
                            lower_offset,
                            lower_inclusive,
                            upper_offset,
                            upper_inclusive,
                            left_min_safe,
                            left_max_safe,
                            right_min_safe,
                            right_max_safe,
                            has_ts_diff,
                        } => {
                            self.u8(0);
                            self.out.extend_from_slice(&lower_offset.to_le_bytes());
                            self.bool(*lower_inclusive);
                            self.out.extend_from_slice(&upper_offset.to_le_bytes());
                            self.bool(*upper_inclusive);
                            self.i64(*left_min_safe);
                            self.i64(*left_max_safe);
                            self.i64(*right_min_safe);
                            self.i64(*right_max_safe);
                            self.bool(*has_ts_diff);
                        }
                        crate::sql::ir::RangeJoinMode::AsofPredecessor => {
                            self.u8(1);
                        }
                    }
                    self.cols(&rp.asof_tie_cols);
                }
            }
            RelNode::Aggregate {
                input,
                group_by,
                aggs,
            } => {
                self.input(*input);
                self.cols(group_by);
                self.len(aggs.len());
                for (col, agg) in aggs {
                    self.u8(match agg.kind {
                        AggKind::CountStar => 0,
                        AggKind::Count => 1,
                        AggKind::Sum => 2,
                        AggKind::Avg => 3,
                        AggKind::Min => 4,
                        AggKind::Max => 5,
                        AggKind::ArgMin => 6,
                        AggKind::ArgMax => 7,
                        AggKind::ArrayAgg => 8,
                        AggKind::StringAgg => 9,
                        AggKind::BitAnd => 10,
                        AggKind::BitOr => 11,
                        AggKind::BitXor => 12,
                        AggKind::Variance { sample, sqrt } => {
                            13 + u8::from(sample) + 2 * u8::from(sqrt)
                        }
                        AggKind::Mode => 17,
                    });
                    self.exprs(&agg.args);
                    self.opt_expr(agg.filter.as_ref());
                    self.bool(agg.distinct);
                    self.order(&agg.order_by);
                    self.ty(agg.output_type);
                    self.col(*col);
                }
            }
            RelNode::Distinct { input } => {
                self.input(*input);
            }
            RelNode::Window {
                input,
                partition_by,
                order_by,
                funcs,
                ..
            } => {
                self.input(*input);
                self.exprs(partition_by);
                self.order(order_by);
                self.len(funcs.len());
                for (col, f) in funcs {
                    self.u8(match f.func {
                        WindowFuncKind::RowNumber => 0,
                        WindowFuncKind::Rank => 1,
                        WindowFuncKind::DenseRank => 2,
                        WindowFuncKind::Lag => 3,
                        WindowFuncKind::Lead => 4,
                        WindowFuncKind::FirstValue => 5,
                        WindowFuncKind::LastValue => 6,
                        WindowFuncKind::CountStar => 7,
                        WindowFuncKind::Count => 8,
                        WindowFuncKind::Sum => 9,
                        WindowFuncKind::Avg => 10,
                        WindowFuncKind::Min => 11,
                        WindowFuncKind::Max => 12,
                        WindowFuncKind::NthValue => 13,
                    });
                    self.exprs(&f.args);
                    self.frame(&f.frame);
                    self.ty(f.output_type);
                    self.col(*col);
                }
            }
            RelNode::TopK {
                input,
                order_by,
                limit,
                offset,
            } => {
                self.input(*input);
                self.order(order_by);
                self.opt_expr(limit.as_ref());
                self.opt_expr(offset.as_ref());
                self.out.push(u8::from(matches!(loc,LogicalOpLocation::Outer(s) if matches!(ops.get(s.0),Some(CircuitOp::TopK{op,..}) if op.bounded()))));
            }
            RelNode::RecursiveGroup { members } => {
                let LogicalOpLocation::Outer(sid) = loc else {
                    return Err(Error::InvalidSchema(
                        "circuit does not match the plan it was lowered from".into(),
                    ));
                };
                let Some(CircuitOp::FixedPoint {
                    bases,
                    captured,
                    op,
                }) = ops.get(sid.0)
                else {
                    return Err(Error::InvalidSchema(
                        "circuit does not match the plan it was lowered from".into(),
                    ));
                };
                self.len(members.len());
                for (m, base) in members.iter().zip(bases) {
                    self.cte_owner(m.cte_id);
                    self.bool(m.mode.distinct());
                    self.cols(&m.output_cols);
                    self.len(m.anchors.len());
                    for &anchor in &m.anchors {
                        self.input(anchor);
                    }
                    self.len(m.steps.len());
                    for &step in &m.steps {
                        self.input(step);
                    }
                    if let Some(base) = base {
                        self.u32(base.0 as u32);
                    }
                }
                self.len(captured.len());
                for cap in captured {
                    self.u32(cap.0 as u32);
                }
                self.bool(op.always_empty_step());
                // Nodes encode expressions and join kinds. Also bind each
                // physical trace ordinal to its variant and input positions.
                for word in op.feedback_layout() {
                    self.u32(word);
                }
            }
            RelNode::RecursiveOutput {
                group,
                cte_id,
                cols,
            } => {
                self.input(*group);
                self.cte_owner(*cte_id);
                self.cols(cols);
            }
            RelNode::RecursiveSelfRef { cte_id, cols, .. } => {
                let LogicalOpLocation::InnerSelfLeaf { owner } = loc else {
                    return Err(Error::InvalidSchema(
                        "circuit does not match the plan it was lowered from".into(),
                    ));
                };
                self.cte_owner(*cte_id);
                self.cols(cols);
                self.u32(owner.0 as u32);
            }
            RelNode::MultiwayJoin { .. } => {
                return Err(Error::ViewNotIncremental(
                    "multiway joins are not supported in materialized views".into(),
                ));
            }
            RelNode::Apply { .. } => {
                return Err(Error::ViewNotIncremental(
                    "correlated subquery (Apply) could not be decorrelated".into(),
                ));
            }
        }
        Ok(())
    }

    fn dir(&mut self, dir: SortKeyDir) {
        self.bool(dir.asc);
        self.bool(dir.nulls_first);
    }

    fn slot(&mut self, id: SlotId, spine: &ColumnarSpine) -> Result<()> {
        self.u32(id.op);
        self.u8(id.role as u8);
        self.bool(id.agg.is_some());
        self.u32(id.agg.unwrap_or(0));
        let schema = spine.schema();
        self.len(schema.fields().len());
        for field in schema.fields() {
            encode_str(field.name(), &mut self.out);
            let ty = arrow_type_to_fdb(field.data_type())?;
            self.ty(ty);
            self.bool(field.is_nullable());
        }
        let dirs = spine.key_spec().sort_dirs(schema);
        self.u8(match spine.key_spec() {
            SpineKeySpec::FullRow => 0,
            SpineKeySpec::SortPrefix { .. } => 1,
            SpineKeySpec::External { .. } => 2,
        });
        if let SpineKeySpec::SortPrefix {
            prefix_cols,
            append_row_tiebreaker,
            ..
        } = spine.key_spec()
        {
            self.len(prefix_cols.len());
            for &(col, _) in prefix_cols {
                self.len(col);
            }
            self.bool(*append_row_tiebreaker);
        }
        self.len(dirs.len());
        for dir in dirs {
            self.dir(dir);
        }
        match spine.key_spec().bloom_extractor() {
            BloomKeyExtractor::FullKey => self.u8(0),
            BloomKeyExtractor::SortPrefix(cols) => {
                self.u8(1);
                self.len(cols.len());
                for (ty, dir) in cols {
                    self.ty(ty);
                    self.dir(dir);
                }
            }
            BloomKeyExtractor::JoinPrefix(types) => {
                self.u8(2);
                self.len(types.len());
                for ty in types {
                    self.ty(ty);
                }
            }
        }
        self.bool(spine.bloom_enabled());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::node_tag;
    use crate::sql::binder::{CteId, JoinKind, TableFuncKind};
    use crate::sql::ir::{ApplyKind, NodeId, RecursiveSelfRole, RelNode};
    use crate::types::{DataType, TableId};

    #[test]
    fn every_plan_node_kind_has_its_own_layout_tag() {
        // F-03: RecursiveOutput reused TableFunc's tag. `node_tag` matches exhaustively, so a
        // new kind must be added here and to the list below.
        let n = NodeId(0);
        let nodes = [
            RelNode::Scan {
                table_id: TableId(1),
                table_name: String::new(),
                schema_version: 0,
                cols: Vec::new(),
                row_id_range: None,
                pushed_filters: Vec::new(),
                index_hint: None,
            },
            RelNode::ViewScan {
                view_name: String::new(),
                registration_id: 0,
                cols: Vec::new(),
            },
            RelNode::Values {
                cols: Vec::new(),
                rows: Vec::new(),
            },
            RelNode::Empty { cols: Vec::new() },
            RelNode::TableFunc {
                input: None,
                kind: TableFuncKind::GenerateSeries {
                    elem_type: DataType::Int64,
                    with_ordinality: false,
                },
                args: Vec::new(),
                output_cols: Vec::new(),
            },
            RelNode::Filter {
                input: n,
                predicates: Vec::new(),
            },
            RelNode::Project {
                input: n,
                exprs: Vec::new(),
            },
            RelNode::UnionAll {
                inputs: Vec::new(),
                output_cols: Vec::new(),
            },
            RelNode::Negate { input: n },
            RelNode::Boundary { input: n },
            RelNode::Join {
                left: n,
                right: n,
                kind: JoinKind::Inner,
                mark_col: None,
                eq_keys: Vec::new(),
                residual: Vec::new(),
                range_pred: None,
                method: None,
            },
            RelNode::Aggregate {
                input: n,
                group_by: Vec::new(),
                aggs: Vec::new(),
            },
            RelNode::Distinct { input: n },
            RelNode::Window {
                input: n,
                partition_by: Vec::new(),
                order_by: Vec::new(),
                funcs: Vec::new(),
                most: None,
            },
            RelNode::TopK {
                input: n,
                order_by: Vec::new(),
                limit: None,
                offset: None,
            },
            RelNode::RecursiveGroup {
                members: Vec::new(),
            },
            RelNode::RecursiveOutput {
                group: n,
                cte_id: CteId(0),
                cols: Vec::new(),
            },
            RelNode::RecursiveSelfRef {
                role: RecursiveSelfRole::Working,
                cte_id: CteId(0),
                cols: Vec::new(),
            },
        ];
        let mut tags: Vec<u8> = nodes
            .iter()
            .map(|node| node_tag(node).expect("node kind has a layout"))
            .collect();
        tags.sort_unstable();
        let before = tags.len();
        tags.dedup();
        assert_eq!(tags.len(), before, "two plan node kinds share a layout tag");

        let apply = RelNode::Apply {
            outer: n,
            inner: n,
            kind: ApplyKind::Inner,
            correlated_cols: Vec::new(),
        };
        assert_eq!(node_tag(&apply), None);
    }

    #[test]
    fn udf_checkpoint_layout_tracks_function_id_event_time_scan_keys_and_spill_restore() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        use arrow_array::{ArrayRef, Int64Array, TimestampMicrosecondArray};

        use super::*;
        use crate::dbsp::ops::SpineFactory;
        use crate::dbsp::view_plan::{check_view_graph, view_circuit, view_graph};
        use crate::exec::batch::rows_to_record_batch;
        use crate::exec::pipeline::memory_tables::MemoryTables;
        use crate::exec::spill::{MemoryManager, SpillManager};
        use crate::exec::udf::{FunctionId, ResolvedUdf, Signature, Udf, UdfBatch, UdfProvider};
        use crate::sql::binder::bind_view_definition;
        use crate::types::{ColumnDef, DataType, Value, ViewRefreshMode};

        struct DoubleUdf(Arc<AtomicUsize>);
        impl Udf for DoubleUdf {
            fn call(&self, batch: UdfBatch<'_>) -> Result<ArrayRef> {
                self.0.fetch_add(1, Ordering::Relaxed);
                let mut vals = Vec::with_capacity(batch.rows);
                for r in 0..batch.rows {
                    let v = match batch.arguments[0].value_at(r)? {
                        Value::Int64(x) => x.wrapping_mul(2),
                        _ => 0,
                    };
                    vals.push(v);
                }
                Ok(Arc::new(Int64Array::from(vals)))
            }
        }

        struct ShiftTsUdf;
        impl Udf for ShiftTsUdf {
            fn call(&self, batch: UdfBatch<'_>) -> Result<ArrayRef> {
                let mut vals = Vec::with_capacity(batch.rows);
                for r in 0..batch.rows {
                    let v = match batch.arguments[0].value_at(r)? {
                        Value::Timestamp(x) => x.wrapping_add(1),
                        _ => 0,
                    };
                    vals.push(v);
                }
                Ok(Arc::new(TimestampMicrosecondArray::from(vals)))
            }
        }

        struct SingleProvider {
            id: FunctionId,
            calls: Arc<AtomicUsize>,
        }
        impl UdfProvider for SingleProvider {
            fn lookup(&self, name: &str) -> Result<Option<ResolvedUdf>> {
                match name {
                    "dbl" => Ok(Some(ResolvedUdf {
                        id: self.id,
                        name: Arc::from("dbl"),
                        signature: Signature::new(&[DataType::Int64], DataType::Int64).unwrap(),
                        immutable: true,
                        implementation: Arc::new(DoubleUdf(Arc::clone(&self.calls))),
                    })),
                    "shift_ts" => Ok(Some(ResolvedUdf {
                        id: FunctionId(self.id.0 + 100),
                        name: Arc::from("shift_ts"),
                        signature: Signature::new(&[DataType::Timestamp], DataType::Timestamp)
                            .unwrap(),
                        immutable: true,
                        implementation: Arc::new(ShiftTsUdf),
                    })),
                    _ => Ok(None),
                }
            }
        }

        struct Catalog(MemoryTables);
        impl CircuitCatalog for Catalog {
            fn lookup_table_schema(&self, id: TableId) -> Result<TableSchema> {
                crate::sql::planner::PlanCatalog::table_schema(&self.0, id)
            }
            fn lookup_view_info(&self, _: &str) -> Option<ViewLookupInfo> {
                None
            }
        }

        let make_circuit = |id: FunctionId, sql: &str, spill: Arc<SpillManager>, budget: usize| {
            let calls = Arc::new(AtomicUsize::new(0));
            let mut mem = MemoryTables::default();
            mem.set_udfs(Some(Arc::new(SingleProvider {
                id,
                calls: Arc::clone(&calls),
            })));
            mem.add_table(
                "t",
                vec![
                    ColumnDef::new("id", DataType::Int64, false),
                    ColumnDef::new("v", DataType::Int64, false),
                    ColumnDef::new("ts", DataType::Timestamp, false),
                ],
                &[],
            );
            let query = bind_view_definition(&mem, sql).unwrap();
            let graph = view_graph(&query, None, &mem, |_| Ok(())).unwrap();
            let catalog = Catalog(mem);
            let meta =
                check_view_graph(&graph, &catalog.0, &catalog, ViewRefreshMode::Sync).unwrap();
            let factory = SpineFactory::ephemeral(
                Arc::new(MemoryManager::from_config(&Default::default())),
                spill,
                budget,
                64,
                None,
            );
            let circuit = view_circuit(
                &graph,
                &meta,
                &catalog,
                ViewRefreshMode::Sync,
                std::iter::once(TableId(1)),
                factory,
            )
            .unwrap();
            (circuit, graph, calls)
        };

        // 1. Fresh handle with same FunctionId -> byte-identical layout + checkpoint restore;
        //    different FunctionId -> distinct layout bytes!
        let spill_dir =
            std::env::temp_dir().join(format!("fdb_n7_ckpt_udf_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&spill_dir);
        std::fs::create_dir_all(&spill_dir).unwrap();
        let spill = Arc::new(SpillManager::open(spill_dir.clone(), true).unwrap());

        let sql_win = "SELECT id, SUM(dbl(v)) OVER (PARTITION BY dbl(v) % 3 ORDER BY dbl(v), id) AS w \
                       FROM t";
        // Tiny spine RAM budget forces spilling runs to disk during checkpoint + replay!
        let (mut c1, g1, _) = make_circuit(FunctionId(42), sql_win, Arc::clone(&spill), 4096);
        let (mut c2, g2, _) = make_circuit(FunctionId(42), sql_win, Arc::clone(&spill), 4096);
        let (c3, g3, _) = make_circuit(FunctionId(99), sql_win, Arc::clone(&spill), 4096);

        let l1 = c1.describe_layout(&g1).unwrap();
        let l2 = c2.describe_layout(&g2).unwrap();
        let l3 = c3.describe_layout(&g3).unwrap();
        assert_eq!(
            l1, l2,
            "fresh handle with same FunctionId must yield identical layout"
        );
        assert_ne!(l1, l3, "changed FunctionId must change layout bytes");

        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("v", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new(
                "ts",
                arrow_schema::DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
                false,
            ),
        ]));
        let seed_rows: Vec<Vec<Value>> = (1..=40)
            .map(|i| vec![Value::Int64(i), Value::Int64(i), Value::Timestamp(i * 1000)])
            .collect();
        let seed_rb = rows_to_record_batch(&schema, &seed_rows).unwrap();
        let empty_views = HashMap::new();
        c1.bootstrap_from_snapshot(|_tid, _proj, add| add(seed_rb.clone()), &empty_views)
            .unwrap();

        let ckpt_dir = spill_dir.join("ckpt");
        std::fs::create_dir_all(&ckpt_dir).unwrap();
        let captured = c1.capture_slots().unwrap();
        let mut restored_runs = HashMap::new();
        for (i, (slot_id, cap)) in captured.into_iter().enumerate() {
            if let Some(run) = cap.export(&spill, &ckpt_dir, i as u64 + 1).unwrap() {
                restored_runs.insert(slot_id, run);
            }
        }
        c2.restore_slots(restored_runs).unwrap();
        let mut step_delta = HashMap::new();
        let add_rb = rows_to_record_batch(
            &schema,
            &[vec![
                Value::Int64(41),
                Value::Int64(41),
                Value::Timestamp(41_000),
            ]],
        )
        .unwrap();
        step_delta.insert(TableId(1), ExecBatch::new(add_rb));
        let p1 = c1.prepare_step(&step_delta, &empty_views).unwrap();
        let p2 = c2.prepare_step(&step_delta, &empty_views).unwrap();
        let cancel = AtomicBool::new(false);
        let collect_snap = |snap: &SpineSnapshot| -> Vec<String> {
            let mut rows = Vec::new();
            let mut it = snap.scan_all(&cancel).unwrap();
            while let Some(eb) = it.next_payload_batch().unwrap() {
                let mut vals = Vec::new();
                eb.append_rows(&mut vals).unwrap();
                let ws = eb.weights_slice();
                for (i, r) in vals.into_iter().enumerate() {
                    rows.push(format!("{} {r:?}", ws.map_or(1, |s| s[i])));
                }
            }
            rows.sort();
            rows
        };
        assert_eq!(collect_snap(p1.out_delta()), collect_snap(p2.out_delta()));
        let _ = c1.apply_prepared(p1);
        let _ = c2.apply_prepared(p2);
        assert_eq!(
            collect_snap(&c1.snapshot_output()),
            collect_snap(&c2.snapshot_output())
        );

        // 2. Event time MUST be a base column: UDF timestamp expression fails event_sources.
        let sql_et = "SELECT id, COUNT(*) OVER (ORDER BY shift_ts(ts) RANGE BETWEEN INTERVAL '1' SECOND PRECEDING AND CURRENT ROW) AS c FROM t";
        let (c_et, _, _) = make_circuit(FunctionId(42), sql_et, Arc::clone(&spill), 64 * 1024);
        assert!(c_et.event_sources(0).is_err());

        // 3. UDF predicate cannot establish a ScanKey for view routing.
        let (c_key, _, _) = make_circuit(
            FunctionId(42),
            "SELECT id FROM t WHERE dbl(v) = 10",
            Arc::clone(&spill),
            64 * 1024,
        );
        assert!(c_key.scan_keys(TableId(1)).is_none());

        // 4. Optimistic LinearCircuitEval also avoids row-0 probe on fixed-width UDF projection.
        let (c_lin, _, lin_calls) = make_circuit(
            FunctionId(42),
            "SELECT id, dbl(v) AS d FROM t",
            Arc::clone(&spill),
            64 * 1024,
        );
        let lin = c_lin
            .linear_eval()
            .expect("pure projection should support optimistic linear eval");
        let batch5 = rows_to_record_batch(&schema, &seed_rows[..5]).unwrap();
        let mut d5 = HashMap::new();
        d5.insert(TableId(1), ExecBatch::new(batch5));
        lin_calls.store(0, Ordering::Relaxed);
        let mem_mgr = Arc::new(MemoryManager::from_config(&Default::default()));
        let cancel = AtomicBool::new(false);
        let outcome = lin.eval_table_deltas(&d5, &mem_mgr, &cancel).unwrap();
        assert!(matches!(outcome, LinearEvalOutcome::Output(ref eb) if eb.num_rows() == 5));
        assert_eq!(lin_calls.load(Ordering::Relaxed), 1);

        drop((c1, c2, c3, c_et, c_key, c_lin, spill));
        let _ = std::fs::remove_dir_all(&spill_dir);
    }
}
