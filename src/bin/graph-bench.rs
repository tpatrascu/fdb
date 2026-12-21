//! `graph-bench`: graph-algorithm workloads over the SQL engine (`specs/graph_reqs.md` §10.4).
//!
//! Generates an RMAT, grid or path graph under `$TMPDIR` (which has to be a local disk), runs
//! the W1, W3, W4, W5, W7, W9 and W12 queries, and reports wall time, recursion rounds, rows per
//! round, hoisted invariant builds, adaptive index/hash rounds, spill bytes and peak memory.
//! It then checks the non-regression gates for ENG-1 (invariant builds do not grow with the
//! round count), ENG-3 (per-round overhead on a 100,000-round path) and ENG-4 (the lazy-build
//! rule against always hashing and always probing: a short local traversal probes the index
//! without building the hash table, a multi-source traversal switches to it, and the configured
//! θ stays near the faster fixed strategy). RMAT W9 also checks the ENG-8 multiway plan and
//! peak intermediate row bound. A failed gate makes the exit status nonzero.
//!
//! Before creating any file it refuses scales whose estimated footprint exceeds half of the
//! available memory or half of the free disk space under `$TMPDIR`. Its directory is removed on
//! exit, including after an error.
//!
//! ```text
//! cargo run --release --bin graph-bench -- [--scale 16] [--edge-factor 16]
//!     [--topology rmat|grid|path] [--queries w1,w3,w4,w5,w7,w9,w12,eng1,eng3,eng4]
//!     [--threads 4] [--mem-mb 512] [--pool-mb 256] [--theta 0.05]
//! ```

use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fdb::{
    Database, DbConfig, ExecutionConfig, ExecutionStats, Result, SqlResult, SqlSession, Value,
};

const ALL_QUERIES: &[&str] = &[
    "w1", "w3", "w4", "w5", "w7", "w9", "w12", "eng1", "eng3", "eng4",
];

/// Rounds of the ENG-3 path traversal and its wall-time and per-round gates.
const ENG3_PATH_ROUNDS: usize = 100_000;
const ENG3_MAX_WALL: Duration = Duration::from_secs(5);
const ENG3_MAX_ROUND: Duration = Duration::from_micros(20);

/// Disk bytes per edge: the PAX row, two secondary index entries, WAL and free space.
const DISK_BYTES_PER_EDGE: u64 = 320;
/// Generator and bulk-load bytes per edge held in memory.
const RAM_BYTES_PER_EDGE: u64 = 64;

#[derive(Debug, Clone)]
struct Options {
    scale: u32,
    edge_factor: usize,
    topology: Topology,
    queries: Vec<String>,
    threads: usize,
    mem_mb: usize,
    pool_mb: usize,
    theta: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Topology {
    Rmat,
    Grid,
    Path,
}

fn usage() -> String {
    format!(
        "usage: graph-bench [--scale LOG2_V] [--edge-factor N] [--topology rmat|grid|path] \
         [--queries {}] [--threads N] [--mem-mb N] [--pool-mb N] [--theta X]",
        ALL_QUERIES.join(",")
    )
}

fn parse_args() -> std::result::Result<Options, String> {
    let mut o = Options {
        scale: 16,
        edge_factor: 16,
        topology: Topology::Rmat,
        queries: ALL_QUERIES.iter().map(|q| q.to_string()).collect(),
        threads: 4,
        mem_mb: ExecutionConfig::default().memory_limit_bytes / (1024 * 1024),
        pool_mb: 256,
        theta: 0.05,
    };
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        if flag == "--help" || flag == "-h" {
            return Err(usage());
        }
        let value = args
            .next()
            .ok_or_else(|| format!("{flag} needs a value\n{}", usage()))?;
        let bad = |e: &dyn std::fmt::Display| format!("{flag} {value}: {e}");
        match flag.as_str() {
            "--scale" => o.scale = value.parse().map_err(|e| bad(&e))?,
            "--edge-factor" => o.edge_factor = value.parse().map_err(|e| bad(&e))?,
            "--topology" => {
                o.topology = match value.as_str() {
                    "rmat" => Topology::Rmat,
                    "grid" => Topology::Grid,
                    "path" => Topology::Path,
                    _ => return Err(bad(&"expected rmat, grid or path")),
                }
            }
            "--queries" => {
                o.queries = value.split(',').map(|q| q.trim().to_lowercase()).collect();
                if let Some(q) = o
                    .queries
                    .iter()
                    .find(|q| !ALL_QUERIES.contains(&q.as_str()))
                {
                    return Err(bad(&format!("unknown query {q}")));
                }
            }
            "--threads" => o.threads = value.parse().map_err(|e| bad(&e))?,
            "--mem-mb" => o.mem_mb = value.parse().map_err(|e| bad(&e))?,
            "--pool-mb" => o.pool_mb = value.parse().map_err(|e| bad(&e))?,
            "--theta" => o.theta = value.parse().map_err(|e| bad(&e))?,
            _ => return Err(format!("unknown flag {flag}\n{}", usage())),
        }
    }
    if !(1..=26).contains(&o.scale) {
        return Err("--scale must be within 1..=26".into());
    }
    if o.edge_factor == 0 || o.threads == 0 || o.mem_mb == 0 || o.pool_mb == 0 {
        return Err("--edge-factor, --threads, --mem-mb and --pool-mb must be positive".into());
    }
    if !(0.0..=1.0).contains(&o.theta) {
        return Err("--theta must be within 0.0..=1.0".into());
    }
    Ok(o)
}

/// Deterministic splitmix64 generator.
struct SplitMix64(u64);

impl SplitMix64 {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn next_f64(&mut self) -> f64 {
        ((self.next_u64() >> 11) as f64) * (1.0 / ((1u64 << 53) as f64))
    }
}

struct Graph {
    vertices: i64,
    /// `(src, dst, weight)`.
    edges: Vec<(i64, i64, f64)>,
}

fn generate(o: &Options) -> Graph {
    let v = 1i64 << o.scale;
    let mut rng = SplitMix64(0x5EED_6A1B ^ u64::from(o.scale));
    let mut edges = Vec::new();
    match o.topology {
        Topology::Rmat => {
            // Kronecker partition probabilities a, b, c (d = 1 - a - b - c) of Graph500.
            let (a, b, c) = (0.57, 0.19, 0.19);
            let m = (v as usize) * o.edge_factor;
            edges.reserve(m);
            for _ in 0..m {
                let (mut src, mut dst) = (0i64, 0i64);
                for bit in 0..o.scale {
                    let r = rng.next_f64();
                    let (s, d) = if r < a {
                        (0, 0)
                    } else if r < a + b {
                        (0, 1)
                    } else if r < a + b + c {
                        (1, 0)
                    } else {
                        (1, 1)
                    };
                    src |= s << bit;
                    dst |= d << bit;
                }
                edges.push((src, dst, 1.0 + (rng.next_u64() % 100) as f64 / 10.0));
            }
        }
        Topology::Grid => {
            let side = 1i64 << o.scale.div_ceil(2);
            let rows = (v + side - 1) / side;
            for r in 0..rows {
                for c in 0..side {
                    let id = r * side + c;
                    if id >= v {
                        break;
                    }
                    for next in [(c + 1 < side).then_some(id + 1), Some(id + side)]
                        .into_iter()
                        .flatten()
                        .filter(|&n| n < v)
                    {
                        let w = 1.0 + (rng.next_u64() % 100) as f64 / 10.0;
                        edges.push((id, next, w));
                        edges.push((next, id, w));
                    }
                }
            }
        }
        Topology::Path => {
            for id in 0..v - 1 {
                edges.push((id, id + 1, 1.0));
            }
        }
    }
    Graph { vertices: v, edges }
}

fn estimated_edges(o: &Options) -> u64 {
    let v = 1u64 << o.scale;
    match o.topology {
        Topology::Rmat => v * o.edge_factor as u64,
        Topology::Grid => 4 * v,
        Topology::Path => v,
    }
}

/// `MemAvailable` from `/proc/meminfo`, in bytes.
fn available_memory() -> Option<u64> {
    let text = std::fs::read_to_string("/proc/meminfo").ok()?;
    let line = text.lines().find(|l| l.starts_with("MemAvailable:"))?;
    let kib: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kib * 1024)
}

/// Free bytes of the file system holding `dir`, from POSIX `df -Pk`.
fn free_disk(dir: &Path) -> Option<u64> {
    let out = std::process::Command::new("df")
        .arg("-Pk")
        .arg(dir)
        .output()
        .ok()?;
    let text = String::from_utf8(out.stdout).ok()?;
    let kib: u64 = text
        .lines()
        .nth(1)?
        .split_whitespace()
        .nth(3)?
        .parse()
        .ok()?;
    Some(kib * 1024)
}

/// File system type of the mount holding `dir`, from `/proc/mounts`.
fn fs_type(dir: &Path) -> Option<String> {
    let dir = dir.canonicalize().ok()?;
    let mounts = std::fs::read_to_string("/proc/mounts").ok()?;
    mounts
        .lines()
        .filter_map(|l| {
            let mut f = l.split_whitespace();
            let (_, point, kind) = (f.next()?, f.next()?, f.next()?);
            dir.starts_with(point)
                .then(|| (point.len(), kind.to_string()))
        })
        .max_by_key(|(len, _)| *len)
        .map(|(_, kind)| kind)
}

/// Refuse a run whose estimated footprint exceeds half the free memory or disk.
fn check_resources(o: &Options, base: &Path) -> std::result::Result<(), String> {
    let edges = estimated_edges(o) + ENG3_PATH_ROUNDS as u64;
    let ram = edges * RAM_BYTES_PER_EDGE + ((o.mem_mb + o.pool_mb) as u64) * 1024 * 1024;
    let disk = edges * DISK_BYTES_PER_EDGE;
    let free_ram = available_memory().ok_or("cannot read MemAvailable from /proc/meminfo")?;
    let free_disk =
        free_disk(base).ok_or_else(|| format!("cannot run df on {}", base.display()))?;
    println!(
        "footprint estimate: {} MiB memory of {} MiB available, {} MiB disk of {} MiB free",
        ram >> 20,
        free_ram >> 20,
        disk >> 20,
        free_disk >> 20
    );
    if ram > free_ram / 2 {
        return Err(format!(
            "refusing: estimated memory {} MiB exceeds half of the available {} MiB; lower --scale, --mem-mb or --pool-mb",
            ram >> 20,
            free_ram >> 20
        ));
    }
    if disk > free_disk / 2 {
        return Err(format!(
            "refusing: estimated disk {} MiB exceeds half of the free {} MiB under {}",
            disk >> 20,
            free_disk >> 20,
            base.display()
        ));
    }
    if let Some(kind) = fs_type(base)
        && matches!(kind.as_str(), "tmpfs" | "ramfs" | "nfs" | "nfs4")
    {
        return Err(format!(
            "refusing: {} is on {kind}; set TMPDIR to a local disk",
            base.display()
        ));
    }
    Ok(())
}

/// Removes the benchmark directory when dropped, also on error and panic.
struct BenchDir(PathBuf);

impl Drop for BenchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn open_db(dir: &Path, o: &Options) -> Result<Arc<Database>> {
    let _ = std::fs::remove_dir_all(dir);
    let mut cfg = DbConfig {
        sync_on_commit: false,
        exec: ExecutionConfig {
            worker_threads: o.threads,
            memory_limit_bytes: o.mem_mb * 1024 * 1024,
            ..ExecutionConfig::default()
        },
        ..DbConfig::default()
    };
    cfg.buffer_pool_pages = (o.pool_mb * 1024 * 1024 / cfg.page_size).max(64);
    Ok(Arc::new(Database::open(dir, cfg)?))
}

/// Create `nodes` and `edges` (indexed on both endpoints) and bulk-load `g`.
fn load(db: &Arc<Database>, g: &Graph) -> Result<Duration> {
    let started = Instant::now();
    let mut s = SqlSession::new(Arc::clone(db));
    s.execute("CREATE TABLE nodes (id BIGINT PRIMARY KEY)")?;
    s.execute("CREATE TABLE edges (src BIGINT NOT NULL, dst BIGINT NOT NULL, w DOUBLE NOT NULL)")?;
    let nodes = db.table_id("nodes")?;
    let edges = db.table_id("edges")?;
    const CHUNK: usize = 1 << 16;
    let mut tx = db.begin_txn();
    for id in 0..g.vertices {
        tx.insert(nodes, vec![Value::Int64(id)])?;
        if (id as usize + 1).is_multiple_of(CHUNK) {
            tx.commit()?;
            tx = db.begin_txn();
        }
    }
    tx.commit()?;
    for chunk in g.edges.chunks(CHUNK) {
        let mut tx = db.begin_txn();
        for &(a, b, w) in chunk {
            tx.insert(
                edges,
                vec![Value::Int64(a), Value::Int64(b), Value::Float64(w)],
            )?;
        }
        tx.commit()?;
    }
    s.execute("CREATE INDEX edges_src ON edges (src)")?;
    s.execute("CREATE INDEX edges_dst ON edges (dst)")?;
    s.execute("CHECKPOINT")?;
    Ok(started.elapsed())
}

struct Measured {
    rows: usize,
    wall: Duration,
    stats: ExecutionStats,
}

fn run_query(s: &mut SqlSession, sql: &str) -> Result<(Measured, SqlResult)> {
    let started = Instant::now();
    let result = s.execute(sql)?;
    let wall = started.elapsed();
    let rows = match &result {
        SqlResult::Query { rows, .. } => rows.len(),
        _ => 0,
    };
    Ok((
        Measured {
            rows,
            wall,
            stats: s.last_exec_stats(),
        },
        result,
    ))
}

fn print_header() {
    println!(
        "| query | wall ms | rows | rounds | frontier rows/round | max frontier | invariant builds | index/hash rounds | spill KiB | peak mem KiB |"
    );
    println!("|{}", " --- |".repeat(10));
}

fn print_row(name: &str, m: &Measured) {
    let st = &m.stats;
    let per_round = if st.recursive_rounds > 0 {
        format!(
            "{:.1}",
            st.recursive_frontier_rows as f64 / st.recursive_rounds as f64
        )
    } else {
        "-".into()
    };
    println!(
        "| {name} | {:.1} | {} | {} | {per_round} | {} | {} | {}/{} | {} | {} |",
        m.wall.as_secs_f64() * 1e3,
        m.rows,
        st.recursive_rounds,
        st.recursive_max_frontier_rows,
        st.recursive_invariant_builds,
        st.recursive_inlj_rounds,
        st.recursive_hash_rounds,
        st.bytes_spilled / 1024,
        st.peak_memory_bytes / 1024,
    );
}

fn workload_sql(name: &str) -> Option<&'static str> {
    Some(match name {
        "w1" => {
            "WITH RECURSIVE bfs(v,lvl) USING KEY (v) AS (
                SELECT 0,0 UNION
                SELECT e.dst,MIN(b.lvl)+1 FROM bfs b JOIN edges e ON e.src=b.v
                WHERE NOT EXISTS (SELECT 1 FROM recurring.bfs s WHERE s.v=e.dst)
                GROUP BY e.dst
            ) SELECT v,lvl FROM bfs"
        }
        "w3" => {
            "WITH RECURSIVE dist(v,d,parent) USING KEY(v) AS (
                SELECT 0,0.0,CAST(NULL AS BIGINT) UNION
                SELECT c.v,c.d,c.p FROM (
                    SELECT e.dst AS v, MIN(f.d+e.w) AS d, ARG_MIN(f.v,f.d+e.w) AS p
                    FROM dist f JOIN edges e ON e.src=f.v GROUP BY e.dst
                ) c LEFT JOIN recurring.dist s ON c.v=s.v
                WHERE s.d IS NULL OR c.d<s.d OR (c.d=s.d AND c.p<s.parent)
            ) SELECT * FROM dist"
        }
        "w4" => {
            "WITH RECURSIVE ue(a,b) AS (SELECT src,dst FROM edges UNION SELECT dst,src FROM edges),
            cc(v,label) USING KEY(v) AS (SELECT id,id FROM nodes UNION
                SELECT c.v,c.label FROM (SELECT u.b AS v, MIN(f.label) AS label
                FROM cc f JOIN ue u ON u.a=f.v GROUP BY u.b) c
                JOIN recurring.cc r ON r.v=c.v WHERE c.label<r.label
            ) SELECT * FROM cc"
        }
        "w5" => {
            "WITH RECURSIVE
            params AS (SELECT CAST(COUNT(*) AS DOUBLE) AS n FROM nodes),
            outdeg AS (SELECT src AS v,COUNT(*) AS deg FROM edges GROUP BY src),
            pr(v,rank,delta,iter) USING KEY(v) AS (
                SELECT id,1.0/p.n,1.0,0 FROM nodes CROSS JOIN params p
                UNION SELECT s.v,s.new_rank,ABS(s.new_rank-s.old_rank),s.iter+1 FROM (
                    SELECT cur.v,cur.rank AS old_rank,cur.iter,
                      (1-0.85)*(1.0/p.n)+0.85*COALESCE(inc.s,0.0)+0.85*dang.mass/p.n AS new_rank
                    FROM pr cur CROSS JOIN params p
                    CROSS JOIN (SELECT COALESCE(SUM(x.rank),0.0) AS mass FROM pr x
                        LEFT JOIN outdeg o ON o.v=x.v WHERE o.v IS NULL) dang
                    LEFT JOIN (SELECT e.dst AS v,SUM(x.rank/o.deg) AS s FROM pr x
                        JOIN edges e ON e.src=x.v JOIN outdeg o ON o.v=x.v GROUP BY e.dst) inc ON inc.v=cur.v
                    WHERE cur.iter<20 AND (SELECT SUM(delta) FROM pr)>1e-9
                ) s
            ) SELECT v,rank FROM pr"
        }
        "w7" => {
            "WITH RECURSIVE ue(a,b) AS (SELECT src,dst FROM edges WHERE src<>dst UNION SELECT dst,src FROM edges WHERE src<>dst),
            deg AS (SELECT a AS v, COUNT(*) AS d FROM ue GROUP BY a),
            core(v,d,alive) USING KEY(v) AS (
                SELECT v,d,d>=2 FROM deg UNION
                SELECT r.v,r.d-x.lost,r.d-x.lost>=2 FROM (
                    SELECT u.b AS v,COUNT(*) AS lost FROM core w JOIN ue u ON u.a=w.v WHERE NOT w.alive GROUP BY u.b
                ) x JOIN recurring.core r ON r.v=x.v WHERE r.alive
            ) SELECT v FROM core WHERE alive"
        }
        "w9" => {
            "WITH ue AS (
                SELECT DISTINCT LEAST(src, dst) AS a, GREATEST(src, dst) AS b
                FROM edges WHERE src <> dst
            )
            SELECT COUNT(*) AS triangles
            FROM ue e1
            JOIN ue e2 ON e2.a = e1.b
            JOIN ue e3 ON e3.a = e1.a AND e3.b = e2.b"
        }
        "w12" => {
            "WITH RECURSIVE
            sp(s,v,dist,sigma) USING KEY(s,v) AS (
                SELECT id,id,0,1.0 FROM nodes WHERE id<1 UNION
                SELECT f.s,e.dst,MIN(f.dist)+1,SUM(f.sigma)
                FROM sp f JOIN edges e ON e.src=f.v
                WHERE NOT EXISTS (SELECT 1 FROM recurring.sp r WHERE r.s=f.s AND r.v=e.dst)
                GROUP BY f.s,e.dst
            ),
            dep(s,v,delta,lvl) USING KEY(s,v) AS (
                SELECT s,v,0.0,dist FROM sp WHERE dist=(SELECT MAX(dist) FROM sp) UNION
                SELECT a.s,a.v,COALESCE(c.x,0.0),a.dist
                FROM sp a CROSS JOIN (SELECT MIN(lvl) AS lvl FROM dep) cur
                LEFT JOIN (SELECT pa.s,pa.v,SUM(pa.sigma/pb.sigma*(1+d.delta)) AS x
                    FROM dep d JOIN sp pb ON pb.v=d.v AND pb.s=d.s JOIN edges e ON e.dst=d.v
                    JOIN sp pa ON pa.s=d.s AND pa.v=e.src AND pa.dist=pb.dist-1 GROUP BY pa.s,pa.v) c
                ON c.v=a.v AND c.s=a.s WHERE cur.lvl>0 AND a.dist=cur.lvl-1
            ) SELECT v,SUM(delta) FROM dep WHERE s<>v GROUP BY v"
        }
        _ => return None,
    })
}

const REACH_FROM: &str = "WITH RECURSIVE r(v) AS (
    SELECT CAST($1 AS BIGINT) UNION SELECT e.dst FROM r JOIN edges e ON e.src=r.v
) SELECT COUNT(*) FROM r";

/// A traversal bounded to `$2` hops from `$1`.
const LOCAL_FROM: &str = "WITH RECURSIVE r(v, d) USING KEY (v) AS (
    SELECT CAST($1 AS BIGINT), 0 UNION
    SELECT e.dst, MIN(r.d) + 1 FROM r JOIN edges e ON e.src = r.v
    WHERE r.d < $2 AND NOT EXISTS (SELECT 1 FROM recurring.r s WHERE s.v = e.dst)
    GROUP BY e.dst
) SELECT COUNT(*) FROM r";

fn run_params(s: &mut SqlSession, sql: &str, params: &[Value]) -> Result<Measured> {
    let started = Instant::now();
    let result = s.execute_params(sql, params)?;
    let wall = started.elapsed();
    let rows = match result {
        SqlResult::Query { rows, .. } => rows.len(),
        _ => 0,
    };
    Ok(Measured {
        rows,
        wall,
        stats: s.last_exec_stats(),
    })
}

struct Gate {
    name: &'static str,
    passed: bool,
    detail: String,
}

/// W9 emits one aggregate row. The join output size is its triangle count.
fn gate_eng8(
    s: &mut SqlSession,
    sql: &str,
    result: &SqlResult,
    stats: &ExecutionStats,
    edges: usize,
) -> Result<Gate> {
    let triangles = if let SqlResult::Query { rows, .. } = result
        && let [row] = rows.as_slice()
        && let [Value::Int64(count)] = row.as_slice()
        && *count >= 0
    {
        *count as u64
    } else {
        return Err(fdb::Error::SqlExec(
            "expected a single W9 triangle count".into(),
        ));
    };
    let plan = s.execute(&format!("EXPLAIN {sql}"))?;
    let multiway = matches!(plan, SqlResult::Query { rows, .. }
        if rows.iter().any(|row| matches!(row.first(), Some(Value::VarChar(line)) if line.contains("MultiwayJoin"))));
    let bound = triangles.saturating_add(edges as u64).saturating_mul(2);
    let peak = stats.multiway_peak_rows;
    Ok(Gate {
        name: "ENG-8 RMAT W9",
        passed: multiway && stats.multiway_joins > 0 && peak >= triangles && peak <= bound,
        detail: format!(
            "MultiwayJoin={multiway}, joins={}, triangles={triangles}, edges={edges}, peak rows={peak}, bound={bound}",
            stats.multiway_joins
        ),
    })
}

/// ENG-1: hoisted invariant builds stay constant as a path traversal's rounds grow 4x.
fn gate_eng1(base: &Path, o: &Options) -> Result<Gate> {
    let mut builds = Vec::new();
    let mut walls = Vec::new();
    for len in [1000i64, 4000] {
        let dir = base.join(format!("eng1_{len}"));
        let db = open_db(&dir, o)?;
        load(
            &db,
            &Graph {
                vertices: len,
                edges: (0..len - 1).map(|i| (i, i + 1, 1.0)).collect(),
            },
        )?;
        let mut s = SqlSession::new(Arc::clone(&db));
        // Hash every round, so the hoisted build is the only table read.
        s.execute("SET recursive_lazy_build_threshold = 0")?;
        let m = run_params(&mut s, REACH_FROM, &[Value::Int64(0)])?;
        print_row(&format!("eng1 path {len}"), &m);
        builds.push(m.stats.recursive_invariant_builds);
        walls.push(m.wall.as_secs_f64());
        drop(s);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
    let ratio = walls[1] / walls[0].max(1e-9);
    Ok(Gate {
        name: "ENG-1 invariant builds independent of rounds",
        passed: builds[0] == builds[1] && builds[0] > 0 && ratio < 8.0,
        detail: format!(
            "builds {} vs {} for 4x rounds, wall ratio {ratio:.2} (linear is 4)",
            builds[0], builds[1]
        ),
    })
}

/// ENG-3: a 100,000-round path traversal on one worker.
fn gate_eng3(base: &Path, o: &Options) -> Result<Gate> {
    let dir = base.join("eng3");
    let single = Options {
        threads: 1,
        ..o.clone()
    };
    let db = open_db(&dir, &single)?;
    let n = ENG3_PATH_ROUNDS as i64;
    load(
        &db,
        &Graph {
            vertices: n,
            edges: (0..n - 1).map(|i| (i, i + 1, 1.0)).collect(),
        },
    )?;
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute(&format!("SET max_recursion_rounds = {}", n + 10))?;
    s.execute("SET recursive_lazy_build_threshold = 0")?;
    let m = run_params(&mut s, REACH_FROM, &[Value::Int64(0)])?;
    print_row("eng3 path 100000", &m);
    drop(s);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
    let per_round = m.wall / m.stats.recursive_rounds.max(1) as u32;
    Ok(Gate {
        name: "ENG-3 per-round overhead",
        passed: m.wall < ENG3_MAX_WALL && per_round <= ENG3_MAX_ROUND,
        detail: format!(
            "{} rounds in {:.2} s, {:.2} µs/round (gates: < {} s, <= {} µs)",
            m.stats.recursive_rounds,
            m.wall.as_secs_f64(),
            per_round.as_secs_f64() * 1e6,
            ENG3_MAX_WALL.as_secs(),
            ENG3_MAX_ROUND.as_micros()
        ),
    })
}

/// Reachability from every vertex below `$1`, as `(source, vertex)` pairs.
const MULTI_FROM: &str = "WITH RECURSIVE r(s, v) AS (
    SELECT id, id FROM nodes WHERE id < $1 UNION
    SELECT r.s, e.dst FROM r JOIN edges e ON e.src = r.v
) SELECT COUNT(*) FROM r";

/// Best of two runs, so the comparison is not skewed by a cold buffer pool.
fn best_of_two(s: &mut SqlSession, sql: &str, params: &[Value]) -> Result<Measured> {
    let first = run_params(s, sql, params)?;
    let second = run_params(s, sql, params)?;
    Ok(if second.wall < first.wall {
        second
    } else {
        first
    })
}

/// ENG-4: benchmarks the lazy-build rule. Each traversal runs with the hash table from the
/// first round (θ = 0), the configured θ, and index probes only (θ = 1):
///
/// - two hops from a low-degree vertex, which should never build the hash table;
/// - a full traversal from the highest-degree vertex, whose mode depends on whether its
///   reachable set passes θ·|E|;
/// - reachability from 64 sources, whose frontier passes θ·|E| within a few rounds.
///
/// The configured θ must land within 1.5x (plus 5 ms) of the faster fixed strategy.
fn gate_eng4(db: &Arc<Database>, g: &Graph, o: &Options) -> Result<Vec<Gate>> {
    let mut degree = vec![0u32; g.vertices as usize];
    for &(a, _, _) in &g.edges {
        degree[a as usize] += 1;
    }
    let low = (0..g.vertices)
        .filter(|&v| degree[v as usize] > 0)
        .min_by_key(|&v| (degree[v as usize], v))
        .unwrap_or(0);
    let hub = (0..g.vertices)
        .max_by_key(|&v| (degree[v as usize], std::cmp::Reverse(v)))
        .unwrap_or(0);
    let sources = 64.min(g.vertices);
    let traversals: [(String, &str, Vec<Value>); 3] = [
        (
            format!("local 2 hops from {low}"),
            LOCAL_FROM,
            vec![Value::Int64(low), Value::Int64(2)],
        ),
        (
            format!("reach from {hub}"),
            REACH_FROM,
            vec![Value::Int64(hub)],
        ),
        (
            format!("reach from {sources} sources"),
            MULTI_FROM,
            vec![Value::Int64(sources)],
        ),
    ];
    let mut s = SqlSession::new(Arc::clone(db));
    let mut adaptive = Vec::new();
    let mut within = true;
    let mut timings = Vec::new();
    for (name, sql, params) in &traversals {
        let mut walls = Vec::new();
        for theta in [0.0, o.theta, 1.0] {
            s.execute(&format!("SET recursive_lazy_build_threshold = {theta}"))?;
            let m = best_of_two(&mut s, sql, params)?;
            print_row(&format!("eng4 {name} θ={theta}"), &m);
            walls.push(m.wall.as_secs_f64() * 1e3);
            if theta == o.theta {
                adaptive.push(m.stats);
            }
        }
        let best = walls[0].min(walls[2]);
        within &= walls[1] <= 1.5 * best + 5.0;
        timings.push(format!(
            "{name}: {:.1} ms vs hash {:.1} / index {:.1}",
            walls[1], walls[0], walls[2]
        ));
    }
    s.execute("RESET recursive_lazy_build_threshold")?;
    let (l, m) = (&adaptive[0], &adaptive[2]);
    Ok(vec![
        Gate {
            name: "ENG-4 local traversal avoids the hash build",
            passed: l.recursive_hash_rounds == 0
                && l.recursive_inlj_rounds > 0
                && l.recursive_invariant_builds == 0,
            detail: format!(
                "index rounds {}, hash rounds {}, invariant builds {}",
                l.recursive_inlj_rounds, l.recursive_hash_rounds, l.recursive_invariant_builds
            ),
        },
        Gate {
            name: "ENG-4 multi-source traversal switches to the hash table",
            passed: m.recursive_hash_rounds > 0 && m.recursive_invariant_builds >= 1,
            detail: format!(
                "index rounds {}, hash rounds {}, invariant builds {}, θ = {}",
                m.recursive_inlj_rounds,
                m.recursive_hash_rounds,
                m.recursive_invariant_builds,
                o.theta
            ),
        },
        Gate {
            name: "ENG-4 configured θ near the faster fixed strategy",
            passed: within,
            detail: timings.join("; "),
        },
    ])
}

fn run(o: &Options, base: &Path) -> Result<Vec<Gate>> {
    let wants = |q: &str| o.queries.iter().any(|x| x == q);
    let mut gates = Vec::new();
    let main_queries: Vec<&String> = o
        .queries
        .iter()
        .filter(|q| workload_sql(q).is_some() || q.as_str() == "eng4")
        .collect();
    if !main_queries.is_empty() {
        let g = generate(o);
        println!(
            "\n## {:?} graph: {} vertices, {} edges, {} threads, memory {} MiB, pool {} MiB, θ = {}\n",
            o.topology,
            g.vertices,
            g.edges.len(),
            o.threads,
            o.mem_mb,
            o.pool_mb,
            o.theta
        );
        let dir = base.join("main");
        let db = open_db(&dir, o)?;
        let loaded = load(&db, &g)?;
        println!("loaded in {:.2} s\n", loaded.as_secs_f64());
        print_header();
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute(&format!("SET recursive_lazy_build_threshold = {}", o.theta))?;
        for q in &main_queries {
            if let Some(sql) = workload_sql(q) {
                let (m, result) = run_query(&mut s, sql)?;
                print_row(q, &m);
                if o.topology == Topology::Rmat && q.as_str() == "w9" {
                    gates.push(gate_eng8(&mut s, sql, &result, &m.stats, g.edges.len())?);
                }
            }
        }
        if wants("eng4") {
            gates.extend(gate_eng4(&db, &g, o)?);
        }
        drop(s);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
    if wants("eng1") || wants("eng3") {
        println!("\n## Path gates\n");
        print_header();
        if wants("eng1") {
            gates.push(gate_eng1(base, o)?);
        }
        if wants("eng3") {
            gates.push(gate_eng3(base, o)?);
        }
    }
    Ok(gates)
}

fn main() -> ExitCode {
    let o = match parse_args() {
        Ok(o) => o,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::from(2);
        }
    };
    let tmp = std::env::temp_dir();
    if let Err(e) = check_resources(&o, &tmp) {
        eprintln!("{e}");
        return ExitCode::from(2);
    }
    let dir = BenchDir(tmp.join(format!("fdb_graph_bench_{}", std::process::id())));
    let _ = std::fs::remove_dir_all(&dir.0);
    if let Err(e) = std::fs::create_dir_all(&dir.0) {
        eprintln!("cannot create {}: {e}", dir.0.display());
        return ExitCode::from(2);
    }
    let gates = match run(&o, &dir.0) {
        Ok(g) => g,
        Err(e) => {
            eprintln!("graph-bench failed: {e}");
            return ExitCode::FAILURE;
        }
    };
    drop(dir);
    if gates.is_empty() {
        return ExitCode::SUCCESS;
    }
    println!("\n## Gates\n");
    println!("| gate | result | detail |");
    println!("| --- | --- | --- |");
    for g in &gates {
        println!(
            "| {} | {} | {} |",
            g.name,
            if g.passed { "pass" } else { "FAIL" },
            g.detail
        );
    }
    if gates.iter().all(|g| g.passed) {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
