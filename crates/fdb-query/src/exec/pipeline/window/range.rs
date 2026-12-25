//! RANGE offsets are measured in sort order. Widening before reversing a
//! descending key keeps the entire UInt64 domain and both timestamp limits.
use super::*;

pub(crate) fn coordinate(v: Value, asc: bool) -> Result<Option<i128>> {
    let n = match v {
        Value::Int32(v) => i128::from(v),
        Value::Int64(v) | Value::Timestamp(v) => i128::from(v),
        Value::UInt64(v) => i128::from(v),
        Value::Null => return Ok(None),
        _ => return Err(Error::SqlExec("invalid RANGE order value".into())),
    };
    Ok(Some(if asc { n } else { -n }))
}

#[derive(Default)]
pub(super) struct RangeCursor {
    low: usize,
    high: usize,
    pub bounds: Option<(usize, usize)>,
}

impl RangeCursor {
    pub fn advance(
        &mut self,
        frame: WindowFrameSpec,
        order: &SortKeySpec,
        peer: std::ops::Range<usize>,
        len: usize,
        mut get: impl FnMut(usize) -> Result<Value>,
    ) -> Result<()> {
        #[cfg(any(test, feature = "test-hooks"))]
        let old = self.low + self.high;
        let center = coordinate(get(peer.start)?, order.asc)?;
        #[cfg(any(test, feature = "test-hooks"))]
        crate::exec::profile::count("range_peer_groups", 1);

        let mut at = |i| -> Result<i128> {
            Ok(
                coordinate(get(i)?, order.asc)?.unwrap_or(if order.nulls_first {
                    i128::MIN
                } else {
                    i128::MAX
                }),
            )
        };
        if let Some(c) = center {
            if let Some(d) = frame.start.distance() {
                while self.low < len && at(self.low)? < c + d {
                    self.low += 1
                }
            }
            if let Some(d) = frame.end.distance() {
                while self.high < len && at(self.high)? <= c + d {
                    self.high += 1
                }
            } else {
                self.high = len
            }
        } else {
            self.low = if frame.start.distance().is_some() {
                peer.start
            } else {
                0
            };
            self.high = if frame.end.distance().is_some() {
                peer.end
            } else {
                len
            };
        }
        #[cfg(any(test, feature = "test-hooks"))]
        crate::exec::profile::count("window_cursor_advances", self.low + self.high - old);
        self.bounds = (self.low < self.high).then(|| (self.low, self.high - 1));
        Ok(())
    }
}
