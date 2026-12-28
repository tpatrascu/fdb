//! Random changes of a table `t (id BIGINT PRIMARY KEY, n BIGINT NOT NULL, pad VARCHAR)` and the rows
//! that it has afterwards. Also used by `device-tests/`, so nothing here refers to other tests.

use std::collections::BTreeMap;

use fdb::{Error, SqlResult, SqlSession, Value};

/// A small generator with a fixed sequence for each seed.
pub struct Rng(pub u64);

impl Rng {
    pub fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        ((self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) % n as u64) as usize
    }

    pub fn pick<T: Clone>(&mut self, values: &[T]) -> T {
        values[self.below(values.len())].clone()
    }
}

/// `n` of every row by its `id`.
pub type Rows = BTreeMap<i64, i64>;

/// The result of a query for two numbers per row.
pub fn read(session: &mut SqlSession, sql: &str) -> Result<Rows, Error> {
    let SqlResult::Query { rows, .. } = session.execute(sql)? else {
        panic!("{sql}");
    };
    Ok(rows
        .into_iter()
        .map(|row| match row[..] {
            [Value::Int64(id), Value::Int64(n)] => (id, n),
            _ => panic!("{row:?}"),
        })
        .collect())
}

/// Change `rows` like the statement that is returned. It inserts up to `max_rows` rows with up to
/// `max_pad` bytes in each.
pub fn change(
    rng: &mut Rng,
    step: i64,
    rows: &mut Rows,
    max_rows: usize,
    max_pad: usize,
) -> String {
    match rng.below(8) {
        0..=4 => {
            let ids = step * 100..step * 100 + 1 + rng.below(max_rows) as i64;
            rows.extend(ids.clone().map(|id| (id, id)));
            let pad = "p".repeat(rng.below(max_pad));
            let values: Vec<_> = ids.map(|id| format!("({id}, {id}, '{pad}')")).collect();
            format!("INSERT INTO t VALUES {}", values.join(", "))
        }
        5 | 6 => {
            let m = 2 + rng.below(9) as i64;
            (rows.iter_mut().filter(|(id, _)| *id % m == 0)).for_each(|(_, n)| *n += 1);
            format!("UPDATE t SET n = n + 1 WHERE id % {m} = 0")
        }
        _ => {
            let m = 3 + rng.below(9) as i64;
            rows.retain(|id, _| id % m != 0);
            format!("DELETE FROM t WHERE id % {m} = 0")
        }
    }
}
