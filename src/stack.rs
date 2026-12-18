//! Stack headroom for recursive statement processing.
//!
//! Relational walks over the plan graph use explicit work lists. Three kinds of
//! recursion remain: the external parser, walks over owned expression trees, and
//! operators that push batches into the next operator. Each is bounded by a budget,
//! but the budget does not fit every caller's stack, least of all in debug builds.
//! These helpers continue on a temporary segment instead of overflowing.

/// Free stack a guarded frame may rely on. It must exceed the deepest unguarded
/// call chain between two guards.
const RED_ZONE: usize = 512 * 1024;
const SEGMENT: usize = 4 * 1024 * 1024;

/// Run one level of a recursion, on a new segment when little stack remains.
/// Costs a thread-local read otherwise.
#[inline]
pub(crate) fn guarded<R>(f: impl FnOnce() -> R) -> R {
    stacker::maybe_grow(RED_ZONE, SEGMENT, f)
}

/// Upper bound for the stack one level of syntax needs while it is parsed, bound
/// and dropped. Debug frames in the parser are several times larger.
const BYTES_PER_LEVEL: usize = if cfg!(debug_assertions) {
    96 * 1024
} else {
    24 * 1024
};
const MAX_SYNTAX_STACK: usize = 64 * 1024 * 1024;

/// Run `f` with stack for syntax trees of at most `levels` levels.
///
/// The parser limits its own recursion, so the recursive part of the cost stops
/// growing at [`MAX_SYNTAX_STACK`]. Loops in the parser build longer left-deep
/// trees. Those only cost small clone and drop frames, covered by the second term.
/// Segments are mapped lazily, so unused headroom takes no memory.
pub(crate) fn with_syntax_headroom<R>(levels: usize, f: impl FnOnce() -> R) -> R {
    let bytes = (levels * BYTES_PER_LEVEL).clamp(RED_ZONE, MAX_SYNTAX_STACK) + levels * 1024;
    stacker::maybe_grow(bytes, bytes, f)
}
