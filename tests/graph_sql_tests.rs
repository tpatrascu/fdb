//! Graph SQL acceptance suite (`specs/graph_reqs.md` §10).
//!
//! Phase G1 initializes the deterministic graph generators, Rust reference oracles,
//! multi-mode execution matrix (`worker_threads ∈ {1, 4}` + forced low-memory spill),
//! and workloads **W9** (triangle count & local clustering coefficient) and **W15**
//! (degree distribution and in-degree / out-degree in one pass).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use fdb::{Database, DbConfig, ExecutionConfig, OrdValue, SqlResult, SqlSession, Value};

static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TestDir(PathBuf);

impl TestDir {
    fn new(tag: &str) -> Self {
        let id = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let dir = std::env::temp_dir().join(format!("fdb_graph_sql_{tag}_{pid}_{id}"));
        let _ = std::fs::remove_dir_all(&dir);
        Self(dir)
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Deterministic splitmix64 PRNG (zero external dependencies).
struct SplitMix64(u64);

impl SplitMix64 {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn next_f64(&mut self) -> f64 {
        // 53-bit uniform in [0, 1).
        ((self.next_u64() >> 11) as f64) * (1.0 / ((1u64 << 53) as f64))
    }
}

/// Directed multigraph test fixture (may include isolated nodes, self-loops, and parallel edges).
#[derive(Debug, Clone)]
struct Graph {
    name: String,
    nodes: Vec<i64>,
    edges: Vec<(i64, i64, f64)>,
}

fn gen_path(n: usize) -> Graph {
    let nodes: Vec<i64> = (0..n as i64).collect();
    let edges: Vec<(i64, i64, f64)> = (0..n.saturating_sub(1) as i64)
        .map(|i| (i, i + 1, 1.0))
        .collect();
    Graph {
        name: format!("path_{n}"),
        nodes,
        edges,
    }
}

fn gen_cycle(n: usize) -> Graph {
    let nodes: Vec<i64> = (0..n as i64).collect();
    let edges: Vec<(i64, i64, f64)> = (0..n as i64)
        .map(|i| (i, (i + 1) % (n as i64), 1.0))
        .collect();
    Graph {
        name: format!("cycle_{n}"),
        nodes,
        edges,
    }
}

fn gen_star(n: usize) -> Graph {
    let nodes: Vec<i64> = (0..n as i64).collect();
    let edges: Vec<(i64, i64, f64)> = (1..n as i64).map(|i| (0, i, 1.0)).collect();
    Graph {
        name: format!("star_{n}"),
        nodes,
        edges,
    }
}

fn gen_grid_2d(rows: usize, cols: usize) -> Graph {
    let n = rows * cols;
    let nodes: Vec<i64> = (0..n as i64).collect();
    let mut edges = Vec::new();
    for r in 0..rows {
        for c in 0..cols {
            let u = (r * cols + c) as i64;
            if c + 1 < cols {
                edges.push((u, (r * cols + c + 1) as i64, 1.0));
            }
            if r + 1 < rows {
                edges.push((u, ((r + 1) * cols + c) as i64, 1.0));
            }
        }
    }
    Graph {
        name: format!("grid_{rows}x{cols}"),
        nodes,
        edges,
    }
}

fn gen_complete(n: usize) -> Graph {
    let nodes: Vec<i64> = (0..n as i64).collect();
    let mut edges = Vec::new();
    for u in 0..n as i64 {
        for v in (u + 1)..n as i64 {
            edges.push((u, v, 1.0));
        }
    }
    Graph {
        name: format!("complete_K{n}"),
        nodes,
        edges,
    }
}

fn gen_disconnected_union() -> Graph {
    // Component 1: triangle 0-1-2, Component 2: K4 on 10..14,
    // Component 3: path 20->21->22, plus isolated vertices 30, 31, and a self-loop on 40.
    let mut nodes: Vec<i64> = vec![0, 1, 2, 10, 11, 12, 13, 20, 21, 22, 30, 31, 40];
    nodes.sort();
    let mut edges = vec![
        (0, 1, 1.0),
        (1, 2, 1.0),
        (2, 0, 1.0),
        (20, 21, 1.0),
        (21, 22, 1.0),
        (40, 40, 2.0),
    ];
    for u in 10..14 {
        for v in (u + 1)..14 {
            edges.push((u, v, 1.0));
        }
    }
    Graph {
        name: "disconnected_union".into(),
        nodes,
        edges,
    }
}

fn gen_erdos_renyi(n: usize, p: f64, seed: u64) -> Graph {
    let mut rng = SplitMix64::new(seed);
    let nodes: Vec<i64> = (0..n as i64).collect();
    let mut edges = Vec::new();
    for u in 0..n as i64 {
        for v in 0..n as i64 {
            if u != v && rng.next_f64() < p {
                edges.push((u, v, 1.0));
            }
        }
    }
    Graph {
        name: format!("erdos_renyi_{n}_{p:.2}"),
        nodes,
        edges,
    }
}

/// RMAT power-law directed multigraph, intentionally retaining self-loops and duplicate edges.
fn gen_rmat(scale: u32, edge_factor: usize, seed: u64) -> Graph {
    let n = 1usize << scale;
    let m = n * edge_factor;
    let mut rng = SplitMix64::new(seed);
    let nodes: Vec<i64> = (0..n as i64).collect();
    let mut edges = Vec::with_capacity(m);
    let (a, b, c) = (0.57, 0.19, 0.19);
    for _ in 0..m {
        let mut u = 0usize;
        let mut v = 0usize;
        for bit in (0..scale).rev() {
            let r = rng.next_f64();
            if r < a {
                // top-left
            } else if r < a + b {
                v |= 1 << bit;
            } else if r < a + b + c {
                u |= 1 << bit;
            } else {
                u |= 1 << bit;
                v |= 1 << bit;
            }
        }
        edges.push((u as i64, v as i64, 1.0));
    }
    Graph {
        name: format!("rmat_s{scale}_ef{edge_factor}"),
        nodes,
        edges,
    }
}

fn standard_graphs() -> Vec<Graph> {
    vec![
        gen_path(16),
        gen_cycle(12),
        gen_star(15),
        gen_grid_2d(4, 5),
        gen_complete(10),
        gen_disconnected_union(),
        gen_erdos_renyi(28, 0.22, 0x5EED_E2E1),
        gen_rmat(5, 8, 0x5EED_24A7), // 32 vertices, 256 edges (self-loops + parallel edges)
    ]
}

fn query_rows(res: SqlResult) -> Vec<Vec<Value>> {
    match res {
        SqlResult::Query { rows, .. } => rows,
        other => panic!("expected Query result, got {other:?}"),
    }
}

fn canonicalize_multiset(rows: &[Vec<Value>]) -> Vec<Vec<OrdValue>> {
    let mut out: Vec<Vec<OrdValue>> = rows
        .iter()
        .map(|r| r.iter().cloned().map(OrdValue).collect())
        .collect();
    out.sort();
    out
}

fn open_graph_db(graph: &Graph, tag: &str) -> (TestDir, Arc<Database>) {
    open_graph_with(
        graph,
        tag,
        ExecutionConfig::default().spill_trigger_ratio,
        4,
    )
}

// Make even the small topology fixtures exercise the disk path under
// the tight statement cap. The default-memory runs still fit in RAM.
fn open_recursive_graph_db(graph: &Graph, tag: &str) -> (TestDir, Arc<Database>) {
    open_graph_with(graph, tag, 0.025, 4)
}

fn open_graph_with(
    graph: &Graph,
    tag: &str,
    spill_trigger_ratio: f64,
    worker_threads: usize,
) -> (TestDir, Arc<Database>) {
    let dir = TestDir::new(&format!("{tag}_{}", graph.name));
    let db = Arc::new(
        Database::open(
            &dir.0,
            DbConfig {
                sync_on_commit: false,
                exec: ExecutionConfig {
                    worker_threads,
                    target_batch_size: 32,
                    spill_trigger_ratio,
                    ..ExecutionConfig::default()
                },
                ..DbConfig::default()
            },
        )
        .unwrap(),
    );
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute("CREATE TABLE nodes (id BIGINT PRIMARY KEY)")
        .unwrap();
    s.execute("CREATE TABLE edges (src BIGINT NOT NULL, dst BIGINT NOT NULL, w DOUBLE NOT NULL)")
        .unwrap();
    s.execute("CREATE INDEX edges_src ON edges (src)").unwrap();
    s.execute("CREATE INDEX edges_dst ON edges (dst)").unwrap();

    let nodes_tid = db.table_id("nodes").unwrap();
    let edges_tid = db.table_id("edges").unwrap();
    let mut tx = db.begin_txn();
    for &id in &graph.nodes {
        tx.insert(nodes_tid, vec![Value::Int64(id)]).unwrap();
    }
    for &(src, dst, w) in &graph.edges {
        tx.insert(
            edges_tid,
            vec![Value::Int64(src), Value::Int64(dst), Value::Float64(w)],
        )
        .unwrap();
    }
    tx.commit().unwrap();
    (dir, db)
}

#[derive(Clone, Copy)]
struct ExecMatrixMode {
    label: &'static str,
    worker_threads: i64,
    memory_limit_bytes: Option<i64>,
}

const EXEC_MATRIX: &[ExecMatrixMode] = &[
    ExecMatrixMode {
        label: "serial_default_mem",
        worker_threads: 1,
        memory_limit_bytes: None,
    },
    ExecMatrixMode {
        label: "parallel4_default_mem",
        worker_threads: 4,
        memory_limit_bytes: None,
    },
    ExecMatrixMode {
        label: "parallel2_tight_spill",
        worker_threads: 2,
        memory_limit_bytes: Some(256 * 1024),
    },
];

fn run_query_matrix(
    db: &Arc<Database>,
    graph_name: &str,
    query_name: &str,
    sql: &str,
    expected: &[Vec<Value>],
) {
    let expected_canon = canonicalize_multiset(expected);
    for mode in EXEC_MATRIX {
        let mut session = SqlSession::new(Arc::clone(db));
        session
            .execute(&format!("SET worker_threads = {}", mode.worker_threads))
            .unwrap();
        if let Some(mem) = mode.memory_limit_bytes {
            session
                .execute(&format!("SET statement_memory_limit_bytes = {mem}"))
                .unwrap();
        }
        let before = db.spill_manager().total_bytes_spilled();
        let rows = query_rows(session.execute(sql).unwrap_or_else(|e| {
            panic!("[{graph_name} / {query_name} / {}] failed: {e}", mode.label)
        }));
        if mode.memory_limit_bytes.is_some() && sql.starts_with("WITH RECURSIVE") {
            assert!(
                db.spill_manager().total_bytes_spilled() > before,
                "{graph_name} {query_name} did not spill"
            );
        }
        assert_eq!(
            canonicalize_multiset(&rows),
            expected_canon,
            "[{graph_name} / {query_name} / {}] result mismatch!\ngot:      {rows:?}\nexpected: {expected:?}",
            mode.label
        );
        assert_eq!(
            db.memory_manager().used_bytes(),
            0,
            "[{graph_name} / {query_name} / {}] memory leak detected",
            mode.label
        );
        assert_eq!(
            db.spill_manager().active_file_count(),
            0,
            "[{graph_name} / {query_name} / {}] leaked spill files",
            mode.label
        );
    }
}

/// Rust reference oracle for W9: simple undirected graph (self-loops removed, parallel edges deduplicated).
/// Returns `(global_triangles, per_vertex_rows: (v, deg, tri, rounded_lcc))`.
fn oracle_w9_triangles_and_lcc(graph: &Graph) -> (i64, Vec<Vec<Value>>) {
    let mut adj: BTreeMap<i64, BTreeSet<i64>> = BTreeMap::new();
    for &v in &graph.nodes {
        adj.entry(v).or_default();
    }
    for &(src, dst, _) in &graph.edges {
        if src == dst {
            continue;
        }
        adj.entry(src).or_default().insert(dst);
        adj.entry(dst).or_default().insert(src);
    }

    let mut global_tris = 0i64;
    let mut per_v_tris: HashMap<i64, i64> = graph.nodes.iter().map(|&v| (v, 0)).collect();
    let verts: Vec<i64> = adj.keys().copied().collect();
    for &a in &verts {
        let na = &adj[&a];
        for &b in na {
            if b <= a {
                continue;
            }
            let nb = &adj[&b];
            for &c in na {
                if c <= b {
                    continue;
                }
                if nb.contains(&c) {
                    global_tris += 1;
                    *per_v_tris.get_mut(&a).unwrap() += 1;
                    *per_v_tris.get_mut(&b).unwrap() += 1;
                    *per_v_tris.get_mut(&c).unwrap() += 1;
                }
            }
        }
    }

    let mut rows = Vec::with_capacity(graph.nodes.len());
    for &v in &verts {
        let deg = adj[&v].len() as i64;
        let tri = per_v_tris[&v];
        let lcc = if deg < 2 {
            0.0
        } else {
            let raw = (2.0 * (tri as f64)) / ((deg * (deg - 1)) as f64);
            (raw * 1e9).round() / 1e9
        };
        rows.push(vec![
            Value::Int64(v),
            Value::Int64(deg),
            Value::Int64(tri),
            Value::Float64(lcc),
        ]);
    }
    (global_tris, rows)
}

/// Rust reference oracle for W15: directed multigraph degrees (counting duplicate edges & self-loops).
/// Returns `(per_vertex_in_out_rows, degree_distribution_rows)`.
fn oracle_w15_degrees(graph: &Graph) -> (Vec<Vec<Value>>, Vec<Vec<Value>>) {
    let mut out_deg: BTreeMap<i64, i64> = BTreeMap::new();
    let mut in_deg: BTreeMap<i64, i64> = BTreeMap::new();
    for &v in &graph.nodes {
        out_deg.insert(v, 0);
        in_deg.insert(v, 0);
    }
    for &(src, dst, _) in &graph.edges {
        *out_deg.entry(src).or_default() += 1;
        *in_deg.entry(dst).or_default() += 1;
    }

    let mut per_vertex = Vec::with_capacity(graph.nodes.len());
    let mut dist: BTreeMap<i64, i64> = BTreeMap::new();
    for &v in out_deg.keys() {
        let od = out_deg[&v];
        let id = in_deg[&v];
        let total = od + id;
        per_vertex.push(vec![
            Value::Int64(v),
            Value::Int64(od),
            Value::Int64(id),
            Value::Int64(total),
        ]);
        *dist.entry(total).or_default() += 1;
    }
    let dist_rows = dist
        .into_iter()
        .map(|(deg, cnt)| vec![Value::Int64(deg), Value::Int64(cnt)])
        .collect();
    (per_vertex, dist_rows)
}

/// W9: Global triangle count and per-vertex local clustering coefficient using binary joins,
/// `GREATEST`/`LEAST` canonical edge orientation (`FN-2`), `ROUND` (`FN-1`), and `RIGHT OUTER JOIN` (`QRY-2`).
#[test]
fn w9_triangle_count_and_local_clustering_coefficient() {
    const W9_GLOBAL_SQL: &str = r#"
        WITH ue AS (
            SELECT DISTINCT LEAST(src, dst) AS a, GREATEST(src, dst) AS b
            FROM edges
            WHERE src <> dst
        )
        SELECT COUNT(*) AS triangles
        FROM ue e1
        JOIN ue e2 ON e2.a = e1.b
        JOIN ue e3 ON e3.a = e1.a AND e3.b = e2.b
    "#;

    const W9_LCC_SQL: &str = r#"
        WITH ue AS (
            SELECT DISTINCT LEAST(src, dst) AS a, GREATEST(src, dst) AS b
            FROM edges
            WHERE src <> dst
        ),
        undirected AS (
            SELECT a AS u, b AS v FROM ue
            UNION ALL
            SELECT b AS u, a AS v FROM ue
        ),
        deg AS (
            SELECT u AS v, COUNT(*) AS d FROM undirected GROUP BY u
        ),
        tris AS (
            SELECT e1.a AS a, e1.b AS b, e2.b AS c
            FROM ue e1
            JOIN ue e2 ON e2.a = e1.b
            JOIN ue e3 ON e3.a = e1.a AND e3.b = e2.b
        ),
        v_tris AS (
            SELECT v, COUNT(*) AS t
            FROM (
                SELECT a AS v FROM tris
                UNION ALL
                SELECT b AS v FROM tris
                UNION ALL
                SELECT c AS v FROM tris
            ) x
            GROUP BY v
        )
        SELECT
            n.id AS v,
            COALESCE(d.d, 0) AS deg,
            COALESCE(t.t, 0) AS tri,
            CASE
                WHEN COALESCE(d.d, 0) < 2 THEN 0.0
                ELSE ROUND(2.0 * COALESCE(t.t, 0) / (d.d * (d.d - 1)), 9)
            END AS lcc
        FROM deg d
        RIGHT OUTER JOIN nodes n ON d.v = n.id
        LEFT OUTER JOIN v_tris t ON t.v = n.id
        ORDER BY n.id
    "#;

    for graph in standard_graphs() {
        let (_dir, db) = open_graph_db(&graph, "w9");
        let (expected_tris, expected_lcc) = oracle_w9_triangles_and_lcc(&graph);

        // Sanity-check known closed forms on classic topologies.
        match graph.name.as_str() {
            "complete_K10" => assert_eq!(expected_tris, 120),
            "path_16" | "star_15" | "grid_4x5" | "cycle_12" => assert_eq!(expected_tris, 0),
            "disconnected_union" => assert_eq!(expected_tris, 1 + 4),
            _ => {}
        }

        run_query_matrix(
            &db,
            &graph.name,
            "w9_global_triangles",
            W9_GLOBAL_SQL,
            &[vec![Value::Int64(expected_tris)]],
        );
        run_query_matrix(
            &db,
            &graph.name,
            "w9_local_clustering_coeff",
            W9_LCC_SQL,
            &expected_lcc,
        );
    }
}

/// W15: In-degree / out-degree in one pass (`AGG-1` `FILTER (WHERE ...)`), combined via
/// `FULL OUTER JOIN` (`QRY-2`), and degree distribution across all 8 graph topologies.
#[test]
fn w15_degree_distribution_and_in_out_degree() {
    // Variant A: single-pass in/out degree with aggregate FILTER (WHERE ...).
    const W15_ONE_PASS_FILTER_SQL: &str = r#"
        WITH endpoints AS (
            SELECT src AS v, TRUE AS is_out FROM edges
            UNION ALL
            SELECT dst AS v, FALSE AS is_out FROM edges
        ),
        deg AS (
            SELECT
                v,
                COUNT(*) FILTER (WHERE is_out) AS out_deg,
                COUNT(*) FILTER (WHERE NOT is_out) AS in_deg
            FROM endpoints
            GROUP BY v
        )
        SELECT
            n.id AS v,
            COALESCE(d.out_deg, 0) AS out_deg,
            COALESCE(d.in_deg, 0) AS in_deg,
            COALESCE(d.out_deg, 0) + COALESCE(d.in_deg, 0) AS total_deg
        FROM nodes n
        LEFT OUTER JOIN deg d ON d.v = n.id
        ORDER BY n.id
    "#;

    // Variant B: separate out-degree and in-degree combined with FULL OUTER JOIN,
    // then RIGHT OUTER JOIN nodes to preserve isolated vertices.
    const W15_FULL_JOIN_SQL: &str = r#"
        WITH out_d AS (
            SELECT src AS v, COUNT(*) AS od FROM edges GROUP BY src
        ),
        in_d AS (
            SELECT dst AS v, COUNT(*) AS id FROM edges GROUP BY dst
        ),
        combined AS (
            SELECT
                COALESCE(o.v, i.v) AS v,
                COALESCE(o.od, 0) AS out_deg,
                COALESCE(i.id, 0) AS in_deg
            FROM out_d o
            FULL OUTER JOIN in_d i ON o.v = i.v
        )
        SELECT
            n.id AS v,
            COALESCE(c.out_deg, 0) AS out_deg,
            COALESCE(c.in_deg, 0) AS in_deg,
            COALESCE(c.out_deg, 0) + COALESCE(c.in_deg, 0) AS total_deg
        FROM combined c
        RIGHT OUTER JOIN nodes n ON c.v = n.id
        ORDER BY n.id
    "#;

    // Degree distribution over total degree (out + in).
    const W15_DISTRIBUTION_SQL: &str = r#"
        WITH out_d AS (
            SELECT src AS v, COUNT(*) AS od FROM edges GROUP BY src
        ),
        in_d AS (
            SELECT dst AS v, COUNT(*) AS id FROM edges GROUP BY dst
        ),
        per_v AS (
            SELECT
                n.id AS v,
                COALESCE(o.od, 0) + COALESCE(i.id, 0) AS total_deg
            FROM nodes n
            LEFT OUTER JOIN out_d o ON o.v = n.id
            LEFT OUTER JOIN in_d i ON i.v = n.id
        )
        SELECT total_deg, COUNT(*) AS vertex_count
        FROM per_v
        GROUP BY total_deg
        ORDER BY total_deg
    "#;

    for graph in standard_graphs() {
        let (_dir, db) = open_graph_db(&graph, "w15");
        let (expected_per_v, expected_dist) = oracle_w15_degrees(&graph);

        run_query_matrix(
            &db,
            &graph.name,
            "w15_one_pass_filter",
            W15_ONE_PASS_FILTER_SQL,
            &expected_per_v,
        );
        run_query_matrix(
            &db,
            &graph.name,
            "w15_full_outer_join",
            W15_FULL_JOIN_SQL,
            &expected_per_v,
        );
        run_query_matrix(
            &db,
            &graph.name,
            "w15_degree_distribution",
            W15_DISTRIBUTION_SQL,
            &expected_dist,
        );
    }
}

/// Larger RMAT scale specifically verifying forced spilling under tight `statement_memory_limit_bytes`
/// for both W9 and W15 while remaining fast and resource-bounded.
#[test]
fn g1_larger_rmat_spills_cleanly_for_w9_and_w15() {
    let graph = gen_rmat(8, 12, 0xCAFE_BABE); // 256 vertices, 3,072 edges (self-loops + duplicates)
    let (_dir, db) = open_graph_db(&graph, "rmat_spill");

    let (expected_tris, _) = oracle_w9_triangles_and_lcc(&graph);
    let (expected_per_v, expected_dist) = oracle_w15_degrees(&graph);

    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute("SET worker_threads = 2").unwrap();
    s.execute("SET statement_memory_limit_bytes = 98304")
        .unwrap(); // 96 KiB -> forces Grace / agg spill

    // W9 global triangles under spill.
    let w9_rows = query_rows(
        s.execute(
            "WITH ue AS (
                 SELECT DISTINCT LEAST(src, dst) AS a, GREATEST(src, dst) AS b
                 FROM edges WHERE src <> dst
             )
             SELECT COUNT(*) FROM ue e1
             JOIN ue e2 ON e2.a = e1.b
             JOIN ue e3 ON e3.a = e1.a AND e3.b = e2.b",
        )
        .unwrap(),
    );
    assert_eq!(w9_rows, vec![vec![Value::Int64(expected_tris)]]);

    // W15 FULL OUTER JOIN + FILTER under spill.
    let w15_rows = query_rows(
        s.execute(
            "WITH out_d AS (SELECT src AS v, COUNT(*) AS od FROM edges GROUP BY src),
                  in_d AS (SELECT dst AS v, COUNT(*) AS id FROM edges GROUP BY dst),
                  comb AS (
                      SELECT COALESCE(o.v, i.v) AS v,
                             COALESCE(o.od, 0) AS od,
                             COALESCE(i.id, 0) AS id
                      FROM out_d o FULL OUTER JOIN in_d i ON o.v = i.v
                  )
             SELECT n.id, COALESCE(c.od, 0), COALESCE(c.id, 0),
                    COALESCE(c.od, 0) + COALESCE(c.id, 0)
             FROM nodes n LEFT JOIN comb c ON c.v = n.id
             ORDER BY n.id",
        )
        .unwrap(),
    );
    assert_eq!(w15_rows, expected_per_v);

    // W15 degree distribution + ARG_MAX/ARG_MIN top-degree vertex check.
    let top_v_rows = query_rows(
        s.execute(
            "WITH endpoints AS (
                 SELECT src AS v, TRUE AS is_out FROM edges
                 UNION ALL
                 SELECT dst AS v, FALSE AS is_out FROM edges
             ),
             deg AS (
                 SELECT v,
                        COUNT(*) FILTER (WHERE is_out) AS od,
                        COUNT(*) FILTER (WHERE NOT is_out) AS id
                 FROM endpoints GROUP BY v
             )
             SELECT ARG_MAX(v, od + id), MAX(od + id) FROM deg",
        )
        .unwrap(),
    );
    // Compute expected ARG_MAX(v, total_deg) with smallest-v tie-break.
    let mut best: Option<(i64, i64)> = None;
    let mut seen_nodes = HashSet::new();
    for &(src, dst, _) in &graph.edges {
        seen_nodes.insert(src);
        seen_nodes.insert(dst);
    }
    for row in &expected_per_v {
        let Value::Int64(v) = row[0] else {
            unreachable!()
        };
        let Value::Int64(total) = row[3] else {
            unreachable!()
        };
        if !seen_nodes.contains(&v) {
            continue;
        }
        best = match best {
            None => Some((v, total)),
            Some((bv, bt)) if total > bt || (total == bt && v < bv) => Some((v, total)),
            other => other,
        };
    }
    let (exp_v, exp_max) = best.unwrap();
    assert_eq!(
        top_v_rows,
        vec![vec![Value::Int64(exp_v), Value::Int64(exp_max)]]
    );

    let dist_rows = query_rows(
        s.execute(
            "WITH out_d AS (SELECT src AS v, COUNT(*) AS od FROM edges GROUP BY src),
                  in_d AS (SELECT dst AS v, COUNT(*) AS id FROM edges GROUP BY dst)
             SELECT COALESCE(o.od, 0) + COALESCE(i.id, 0) AS d, COUNT(*)
             FROM nodes n
             LEFT JOIN out_d o ON o.v = n.id
             LEFT JOIN in_d i ON i.v = n.id
             GROUP BY COALESCE(o.od, 0) + COALESCE(i.id, 0)
             ORDER BY d",
        )
        .unwrap(),
    );
    assert_eq!(dist_rows, expected_dist);

    assert_eq!(db.memory_manager().used_bytes(), 0);
    assert_eq!(db.spill_manager().active_file_count(), 0);
}

const BFS: &str = "WITH RECURSIVE bfs(v,lvl) USING KEY (v) AS (
    SELECT 0,0 UNION
    SELECT e.dst,MIN(b.lvl)+1 FROM bfs b JOIN edges e ON e.src=b.v
    WHERE NOT EXISTS (SELECT 1 FROM recurring.bfs s WHERE s.v=e.dst)
    GROUP BY e.dst
) SELECT v,lvl FROM bfs";

const REACH: &str = "WITH RECURSIVE r(v) AS (
    SELECT 0 UNION SELECT e.dst FROM r JOIN edges e ON e.src=r.v
) SELECT v FROM r";

fn ints(xs: &[i64]) -> Vec<Value> {
    xs.iter().copied().map(Value::Int64).collect()
}

fn distances(g: &Graph, source: i64) -> BTreeMap<i64, i64> {
    let mut dist = BTreeMap::from([(source, 0)]);
    let mut queue = std::collections::VecDeque::from([source]);
    while let Some(u) = queue.pop_front() {
        let d = dist[&u] + 1;
        for &(_, v, _) in g.edges.iter().filter(|e| e.0 == u) {
            if let std::collections::btree_map::Entry::Vacant(slot) = dist.entry(v) {
                slot.insert(d);
                queue.push_back(v);
            }
        }
    }
    dist
}

fn adjacency(g: &Graph) -> BTreeMap<i64, BTreeSet<i64>> {
    let mut adj: BTreeMap<_, _> = g.nodes.iter().map(|&v| (v, BTreeSet::new())).collect();
    for &(a, b, _) in &g.edges {
        if a != b {
            adj.get_mut(&a).unwrap().insert(b);
            adj.get_mut(&b).unwrap().insert(a);
        }
    }
    adj
}

#[test]
fn w1_to_w4_frontier_reachability_distances_and_components() {
    for graph in standard_graphs() {
        let (_dir, db) = open_recursive_graph_db(&graph, "w1_w4");
        let run = |name, sql, expected: Vec<Vec<Value>>| {
            run_query_matrix(&db, &graph.name, name, sql, &expected)
        };
        let d = distances(&graph, 0);
        run("W1", BFS, d.iter().map(|(&v, &d)| ints(&[v, d])).collect());
        run("W2", REACH, d.keys().map(|&v| ints(&[v])).collect());
        let adj = adjacency(&graph);
        let mut component = BTreeMap::new();
        for &src in &graph.nodes {
            let mut work = vec![src];
            while let Some(v) = work.pop() {
                if let std::collections::btree_map::Entry::Vacant(e) = component.entry(v) {
                    e.insert(src);
                    work.extend(adj[&v].iter().copied());
                }
            }
        }
        run(
            "W2 undirected",
            "WITH RECURSIVE r(v) AS (
            SELECT 0 UNION SELECT e.dst FROM r JOIN edges e ON e.src=r.v
            UNION SELECT DISTINCT e.src FROM r JOIN edges e ON e.dst=r.v
            ) SELECT v FROM r",
            component
                .iter()
                .filter(|(_, l)| **l == 0)
                .map(|(&v, _)| ints(&[v]))
                .collect(),
        );

        let mut paths = BTreeMap::from([(0, (0.0, None))]);
        for _ in &graph.nodes {
            for &(a, b, w) in &graph.edges {
                if let Some(&(prev, _)) = paths.get(&a) {
                    let cand = (prev + w, Some(a));
                    if paths.get(&b).is_none_or(|&old| cand < old) {
                        paths.insert(b, cand);
                    }
                }
            }
        }
        run(
            "W3",
            "WITH RECURSIVE dist(v,d,parent) USING KEY(v) AS (
            SELECT 0,0.0,CAST(NULL AS BIGINT) UNION
            SELECT c.v,c.d,c.p FROM (
                SELECT e.dst AS v, MIN(f.d+e.w) AS d, ARG_MIN(f.v,f.d+e.w) AS p
                FROM dist f JOIN edges e ON e.src=f.v GROUP BY e.dst
            ) c LEFT JOIN recurring.dist s ON c.v=s.v
            WHERE s.d IS NULL OR c.d<s.d OR (c.d=s.d AND c.p<s.parent)
            ) SELECT * FROM dist",
            paths
                .into_iter()
                .map(|(v, (d, p))| {
                    vec![
                        Value::Int64(v),
                        Value::Float64(d),
                        p.map_or(Value::Null, Value::Int64),
                    ]
                })
                .collect(),
        );
        run(
            "W4",
            "WITH RECURSIVE ue(a,b) AS (SELECT src,dst FROM edges UNION SELECT dst,src FROM edges),
            cc(v,label) USING KEY(v) AS (SELECT id,id FROM nodes UNION
                SELECT c.v,c.label FROM (SELECT u.b AS v, MIN(f.label) AS label
                FROM cc f JOIN ue u ON u.a=f.v GROUP BY u.b) c
                JOIN recurring.cc r ON r.v=c.v WHERE c.label<r.label
            ) SELECT * FROM cc",
            component.iter().map(|(&v, &l)| ints(&[v, l])).collect(),
        );
    }
}

#[test]
fn keyed_recursion_snapshots_duplicates_and_limits() {
    use fdb::{Error, RecursionLimitKind};
    let (_dir, db) = open_graph_db(&gen_path(6), "keyed");
    let mut s = SqlSession::new(db.clone());
    let plan = format!(
        "{:?}",
        query_rows(s.execute(&format!("EXPLAIN {BFS}")).unwrap())
    );
    assert!(
        plan.contains("KeyedStateLookupJoin") && plan.contains("[hoisted]"),
        "{plan}"
    );
    for (round, body) in [
        (0, "SELECT 1,1 UNION SELECT 1,2 UNION SELECT * FROM r"),
        (
            1,
            "SELECT 1,1 UNION SELECT * FROM r UNION ALL SELECT * FROM r",
        ),
        (
            0,
            "SELECT NULL::BIGINT,1 UNION ALL SELECT NULL::BIGINT,2 UNION SELECT * FROM r",
        ),
    ] {
        let sql = format!("WITH RECURSIVE r(k,x) USING KEY (k) AS ({body}) SELECT * FROM r");
        assert!(
            matches!(s.execute(&sql),Err(Error::DuplicateRecursiveKey {round:r,..}) if r==round),
            "{sql}"
        );
    }
    for (op, expected) in [("=", 0), ("IS NOT DISTINCT FROM", 2)] {
        let sql = format!(
            "WITH RECURSIVE r(k,x) USING KEY (k) AS (
            SELECT NULL::BIGINT,0 UNION SELECT f.k,s.x+1 FROM r f
            JOIN recurring.r s ON f.k {op} s.k WHERE f.x<2
        ) SELECT * FROM r"
        );
        assert_eq!(
            query_rows(s.execute(&sql).unwrap()),
            vec![vec![Value::Null, Value::Int64(expected)]]
        );
    }
    // Both rows are emitted twice, but only key 2 changes. On the second
    // iteration COUNT(*) sees one working row by default and two with KEEP.
    for (keep, expected) in [("", 3), ("KEEP UNCHANGED", 4)] {
        let sql = format!(
            "WITH RECURSIVE r(k,x) USING KEY(k) {keep} AS (
            SELECT 1,0 UNION SELECT 2,0 UNION ALL
            SELECT k, CASE WHEN k=1 THEN 0 ELSE x+(SELECT COUNT(*) FROM r) END
            FROM r WHERE (SELECT MAX(x) FROM r)<3
        ) SELECT * FROM r ORDER BY k"
        );
        assert_eq!(
            query_rows(s.execute(&sql).unwrap()),
            vec![ints(&[1, 0]), ints(&[2, expected])]
        );
    }
    s.execute("SET max_recursion_rounds=3").unwrap();
    let stable =
        "WITH RECURSIVE r(k,x) USING KEY(k) AS (SELECT 1,1 UNION SELECT * FROM r) SELECT * FROM r";
    assert_eq!(query_rows(s.execute(stable).unwrap()), vec![ints(&[1, 1])]);
    assert!(matches!(
        s.execute(&stable.replace("KEY(k)", "KEY(k) KEEP UNCHANGED")),
        Err(Error::RecursionLimitExceeded {
            kind: RecursionLimitKind::Rounds,
            count: 4,
            ..
        })
    ));
    s.execute("SET max_recursion_rows=1").unwrap();
    assert!(matches!(
        s.execute(BFS),
        Err(Error::RecursionLimitExceeded {
            kind: RecursionLimitKind::Rows,
            count: 2,
            ..
        })
    ));
    s.execute("RESET ALL").unwrap();
    for bad in [
        "WITH r(k) USING KEY(k) AS (SELECT 1) SELECT * FROM r",
        "WITH RECURSIVE r(k) USING KEY(k) AS (SELECT 1) SELECT * FROM r",
        "WITH RECURSIVE r(k) USING KEY(k,k) AS (SELECT 1 UNION SELECT k FROM r) SELECT * FROM r",
        "WITH RECURSIVE r(k) USING KEY(x) AS (SELECT 1 UNION SELECT k FROM r) SELECT * FROM r",
        "SELECT * FROM recurring.edges",
        "WITH RECURSIVE r(k) AS (SELECT 1 UNION SELECT k FROM recurring.r) SELECT * FROM r",
        "WITH RECURSIVE r(k) AS (SELECT 1 UNION SELECT k FROM r UNION ALL SELECT k FROM r) SELECT * FROM r",
    ] {
        assert!(s.execute(bad).is_err(), "{bad}");
    }
    assert!(
        matches!(s.execute(&format!("CREATE MATERIALIZED VIEW bad AS {stable}")),Err(Error::ViewNotIncremental(ref msg)) if msg.contains("USING KEY"))
    );
    assert_eq!(db.memory_manager().used_bytes(), 0);
    assert_eq!(db.spill_manager().active_file_count(), 0);
}

#[test]
#[ignore = "release latency gate, run on an idle host"]
fn g2_path_latency() {
    let dir = TestDir::new("latency");
    let mut cfg = DbConfig {
        sync_on_commit: false,
        ..Default::default()
    };
    cfg.exec.worker_threads = 1;
    cfg.exec.max_recursion_rounds = 100_000;
    let db = Arc::new(Database::open(&dir.0, cfg).unwrap());
    let mut s = SqlSession::new(db.clone());
    s.execute("CREATE TABLE edges(src BIGINT NOT NULL,dst BIGINT NOT NULL)")
        .unwrap();
    let tid = db.table_id("edges").unwrap();
    for start in (0..99_999).step_by(1000) {
        let mut tx = db.begin_txn();
        for v in start..(start + 1000).min(99_999) {
            tx.insert(tid, ints(&[v, v + 1])).unwrap();
        }
        tx.commit().unwrap();
    }
    for (name, sql, limit_ms) in [
        (
            "UNION",
            REACH.replace("SELECT v FROM r", "SELECT COUNT(*) FROM r"),
            2000,
        ),
        (
            "BFS",
            BFS.replace("SELECT v,lvl FROM bfs", "SELECT MAX(lvl)+1 FROM bfs"),
            5000,
        ),
    ] {
        let start = std::time::Instant::now();
        let rows = query_rows(s.execute(&sql).unwrap());
        let elapsed = start.elapsed();
        eprintln!(
            "{name} 100k path: {elapsed:?}, {:.2} us/round",
            elapsed.as_secs_f64() * 10.
        );
        assert_eq!(rows, vec![ints(&[100000])]);
        assert_eq!(db.memory_manager().used_bytes(), 0);
        assert_eq!(db.spill_manager().active_file_count(), 0);
        assert!(elapsed < std::time::Duration::from_millis(limit_ms));
    }
}

// Relaxation may differ from the oracle's left-to-right f64 additions.
// The independent oracle uses 1e-9 absolute tolerance. The three engine
// executions must still agree bit-for-bit.
fn float_matrix(db: &Arc<Database>, g: &Graph, sql: &str, expected: &BTreeMap<i64, f64>) {
    let mut baseline = None;
    for mode in EXEC_MATRIX {
        let mut s = SqlSession::new(db.clone());
        s.execute(&format!("SET worker_threads = {}", mode.worker_threads))
            .unwrap();
        if let Some(mem) = mode.memory_limit_bytes {
            s.execute(&format!("SET statement_memory_limit_bytes = {mem}"))
                .unwrap();
        }
        let before = db.spill_manager().total_bytes_spilled();
        let rows = query_rows(
            s.execute(sql)
                .unwrap_or_else(|e| panic!("{} {} {e}\n{sql}", g.name, mode.label)),
        );
        if mode.memory_limit_bytes.is_some() {
            assert!(
                db.spill_manager().total_bytes_spilled() > before,
                "{} did not spill",
                g.name
            );
        }
        let actual: BTreeMap<_, _> = rows
            .iter()
            .map(|r| match r.as_slice() {
                [Value::Int64(v), Value::Float64(x)] => (*v, *x),
                _ => panic!("{r:?}"),
            })
            .collect();
        assert_eq!(rows.len(), expected.len());
        assert_eq!(actual.len(), expected.len());
        for (v, x) in expected {
            assert!(
                (actual[v] - x).abs() <= 1e-9,
                "{} {} v={v} expected {x} got {}",
                g.name,
                mode.label,
                actual[v]
            );
        }
        let result = canonicalize_multiset(&rows);
        assert_eq!(&result, baseline.get_or_insert_with(|| result.clone()));
        assert_eq!(db.memory_manager().used_bytes(), 0);
        assert_eq!(db.spill_manager().active_file_count(), 0);
    }
}

#[test]
fn w5_w6_pagerank_and_personalized_rank() {
    for g in standard_graphs() {
        let (_dir, db) = open_recursive_graph_db(&g, "rank");
        let n = g.nodes.len() as f64;
        let mut degree = HashMap::new();
        for &(u, _, _) in &g.edges {
            *degree.entry(u).or_insert(0) += 1;
        }
        for personal in [false, true] {
            let mut rank: BTreeMap<_, _> = g.nodes.iter().map(|&v| (v, 1.0 / n)).collect();
            for _ in 0..50 {
                let dangling: f64 = rank
                    .iter()
                    .filter(|(v, _)| !degree.contains_key(v))
                    .map(|(_, x)| *x)
                    .sum();
                let mut next: BTreeMap<_, _> = g
                    .nodes
                    .iter()
                    .map(|&v| {
                        let teleport = if personal { f64::from(v == 0) } else { 1.0 / n };
                        (v, 0.15 * teleport + 0.85 * dangling / n)
                    })
                    .collect();
                for &(u, v, _) in &g.edges {
                    *next.get_mut(&v).unwrap() += 0.85 * rank[&u] / degree[&u] as f64;
                }
                let diff: f64 = next.iter().map(|(v, x)| (x - rank[v]).abs()).sum();
                rank = next;
                if diff <= 1e-9 {
                    break;
                }
            }
            let teleport = if personal {
                "CASE WHEN cur.v=0 THEN 1.0 ELSE 0.0 END"
            } else {
                "1.0/p.n"
            };
            let score = if personal {
                for x in rank.values_mut() {
                    *x = x.sqrt();
                }
                "SQRT(rank)"
            } else {
                "rank"
            };
            let sql = format!("WITH RECURSIVE
                params AS (SELECT CAST(COUNT(*) AS DOUBLE) AS n FROM nodes),
                outdeg AS (SELECT src AS v,COUNT(*) AS deg FROM edges GROUP BY src),
                pr(v,rank,delta,iter) USING KEY(v) AS (
                    SELECT id,1.0/p.n,1.0,0 FROM nodes CROSS JOIN params p
                    UNION SELECT s.v,s.new_rank,ABS(s.new_rank-s.old_rank),s.iter+1 FROM (
                        SELECT cur.v,cur.rank AS old_rank,cur.iter,
                          (1-0.85)*({teleport})+0.85*COALESCE(inc.s,0.0)+0.85*dang.mass/p.n AS new_rank
                        FROM pr cur CROSS JOIN params p
                        CROSS JOIN (SELECT COALESCE(SUM(x.rank),0.0) AS mass FROM pr x
                            LEFT JOIN outdeg o ON o.v=x.v WHERE o.v IS NULL) dang
                        LEFT JOIN (SELECT e.dst AS v,SUM(x.rank/o.deg) AS s FROM pr x
                            JOIN edges e ON e.src=x.v JOIN outdeg o ON o.v=x.v GROUP BY e.dst) inc ON inc.v=cur.v
                        WHERE cur.iter<50 AND (SELECT SUM(delta) FROM pr)>1e-9
                    ) s
                ) SELECT v,{score} FROM pr");
            float_matrix(&db, &g, &sql, &rank);
        }
    }
}

#[test]
fn w7_w8_w11_core_peeling_dag_levels_and_communities() {
    for g in standard_graphs() {
        let (_dir, db) = open_recursive_graph_db(&g, "peel");
        let run = |name, sql, expected: Vec<Vec<Value>>| {
            run_query_matrix(&db, &g.name, name, sql, &expected)
        };
        let adj = adjacency(&g);
        let mut alive: BTreeSet<_> = g.nodes.iter().copied().collect();
        loop {
            let remove: Vec<_> = alive
                .iter()
                .copied()
                .filter(|v| adj[v].intersection(&alive).count() < 2)
                .collect();
            if remove.is_empty() {
                break;
            }
            for v in remove {
                alive.remove(&v);
            }
        }
        run("W7","WITH RECURSIVE ue(a,b) AS (SELECT src,dst FROM edges WHERE src<>dst UNION SELECT dst,src FROM edges WHERE src<>dst),
            deg AS (SELECT a AS v, COUNT(*) AS d FROM ue GROUP BY a),
            core(v,d,alive) USING KEY(v) AS (
                SELECT v,d,d>=2 FROM deg UNION
                SELECT r.v,r.d-x.lost,r.d-x.lost>=2 FROM (
                    SELECT u.b AS v,COUNT(*) AS lost FROM core w JOIN ue u ON u.a=w.v WHERE NOT w.alive GROUP BY u.b
                ) x JOIN recurring.core r ON r.v=x.v WHERE r.alive
            ) SELECT v FROM core WHERE alive",alive.into_iter().map(|v|ints(&[v])).collect());

        // Orient the acyclic subset by increasing vertex ID.
        let mut longest = BTreeMap::new();
        for &v in &g.nodes {
            let d = g
                .edges
                .iter()
                .filter(|&&(u, w, _)| w == v && u < v)
                .map(|e| longest[&e.0] + 1)
                .max()
                .unwrap_or(0);
            longest.insert(v, d);
        }
        run(
            "W8",
            "WITH RECURSIVE levels(v,d) USING KEY(v) AS (
            SELECT id,0 FROM nodes UNION ALL
            SELECT c.v,c.d FROM (SELECT e.dst AS v,MAX(f.d)+1 AS d FROM levels f
                JOIN edges e ON e.src=f.v WHERE e.src<e.dst GROUP BY e.dst) c
            JOIN recurring.levels r ON c.v=r.v WHERE c.d>r.d
        ) SELECT * FROM levels",
            longest.into_iter().map(|(v, d)| ints(&[v, d])).collect(),
        );

        let mut label: BTreeMap<_, _> = g.nodes.iter().map(|&v| (v, v)).collect();
        for _ in 0..5 {
            label = adj
                .iter()
                .map(|(&v, neigh)| {
                    let mut counts = BTreeMap::new();
                    for u in neigh {
                        *counts.entry(label[u]).or_insert(0) += 1;
                    }
                    let winner = counts
                        .into_iter()
                        .max_by_key(|&(l, c)| (c, -l))
                        .map_or(v, |x| x.0);
                    (v, winner)
                })
                .collect();
        }
        run("W11","WITH RECURSIVE ue(a,b) AS (SELECT src,dst FROM edges WHERE src<>dst UNION SELECT dst,src FROM edges WHERE src<>dst),
            comm(v,l,it) USING KEY(v) AS (SELECT id,id,0 FROM nodes UNION
                SELECT c.v,ARG_MAX(c.l,c.votes),c.it+1 FROM (
                   SELECT e.b AS v,f.l,f.it,COUNT(*) AS votes FROM comm f JOIN ue e ON e.a=f.v
                   WHERE f.it<5 GROUP BY e.b,f.l,f.it
                ) c GROUP BY c.v,c.it
            ) SELECT v,l FROM comm",label.into_iter().map(|(v,l)|ints(&[v,l])).collect());
    }
}

#[test]
fn w12_brandes_shortest_paths_and_dependencies() {
    for g in standard_graphs() {
        let (_dir, db) = open_recursive_graph_db(&g, "brandes");
        for sources in [1, 2] {
            let mut total = BTreeMap::new();
            for &src in g.nodes.iter().take(sources) {
                let d = distances(&g, src);
                let mut order: Vec<_> = d.keys().copied().collect();
                order.sort_by_key(|v| d[v]);
                let mut sigma = BTreeMap::from([(src, 1.0)]);
                for &v in &order {
                    for &(_, w, _) in g.edges.iter().filter(|e| e.0 == v && d[&e.1] == d[&v] + 1) {
                        *sigma.entry(w).or_insert(0.) += sigma[&v];
                    }
                }
                let mut dep = BTreeMap::new();
                for &v in order.iter().rev() {
                    let delta = g
                        .edges
                        .iter()
                        .filter(|e| e.0 == v && d[&e.1] == d[&v] + 1)
                        .map(|e| sigma[&v] / sigma[&e.1] * (1. + dep[&e.1]))
                        .sum::<f64>();
                    dep.insert(v, delta);
                    if v != src {
                        *total.entry(v).or_insert(0.) += delta;
                    }
                }
            }
            let sql = format!("WITH RECURSIVE
                sp(s,v,dist,sigma) USING KEY(s,v) AS (
                    SELECT id,id,0,1.0 FROM nodes WHERE id<{sources} UNION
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
                ) SELECT v,SUM(delta) FROM dep WHERE s<>v GROUP BY v");
            float_matrix(&db, &g, &sql, &total);
        }
    }
}

#[test]
fn keyed_spill_preserves_snapshots_replacements_and_cancellation() {
    let (_dir, db) = open_graph_db(&gen_path(768), "state_spill");
    let mut s = SqlSession::new(db.clone());
    s.execute("SET statement_memory_limit_bytes=262144")
        .unwrap();
    s.execute("SET worker_threads=2").unwrap();
    let before = db.spill_manager().total_bytes_spilled();
    let sql = "WITH RECURSIVE r(k,x,i) USING KEY(k) AS (
        SELECT id,id,0 FROM nodes
        UNION ALL
        SELECT w.k,s.x,w.i+1 FROM r w JOIN recurring.r s ON s.k=(w.k+1)%768 WHERE w.i<3
    ) SELECT k,x FROM r ORDER BY k";
    let rows = query_rows(s.execute(sql).unwrap());
    assert_eq!(
        rows,
        (0..768)
            .map(|k| ints(&[k, (k + 3) % 768]))
            .collect::<Vec<_>>()
    );
    assert!(db.spill_manager().total_bytes_spilled() > before);
    assert_eq!(db.memory_manager().used_bytes(), 0);
    assert_eq!(db.spill_manager().active_file_count(), 0);

    // Equal keys are separated by many batches, including after promotion.
    let duplicate = "WITH RECURSIVE r(k,x) USING KEY(k) AS (
        SELECT id%512,id FROM nodes UNION ALL SELECT * FROM r
    ) SELECT * FROM r";
    assert!(matches!(
        s.execute(duplicate),
        Err(fdb::Error::DuplicateRecursiveKey { round: 0, .. })
    ));
    assert_eq!(db.memory_manager().used_bytes(), 0);
    assert_eq!(db.spill_manager().active_file_count(), 0);

    let token = fdb::CancelToken::new();
    let other = token.clone();
    let monitor = db.clone();
    let cancel = std::thread::spawn(move || {
        let start = std::time::Instant::now();
        while monitor.spill_manager().active_file_count() == 0 && start.elapsed().as_secs() < 5 {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        other.cancel();
    });
    let result = s.execute_stream_params_with_token(&sql.replace("w.i<3", "w.i<1000"), &[], token);
    cancel.join().unwrap();
    assert!(matches!(result, Err(fdb::Error::Cancelled)));
    drop(result);
    assert_eq!(db.memory_manager().used_bytes(), 0);
    assert_eq!(db.spill_manager().active_file_count(), 0);
}

fn run_query_matrix_params(
    db: &Arc<Database>,
    graph_name: &str,
    query_name: &str,
    sql: &str,
    params: &[Value],
    expected: &[Vec<Value>],
) -> bool {
    let expected_canon = canonicalize_multiset(expected);
    let mut spilled_in_tight_mode = false;
    for mode in EXEC_MATRIX {
        let mut session = SqlSession::new(Arc::clone(db));
        session
            .execute(&format!("SET worker_threads = {}", mode.worker_threads))
            .unwrap();
        if let Some(mem) = mode.memory_limit_bytes {
            session
                .execute(&format!("SET statement_memory_limit_bytes = {mem}"))
                .unwrap();
        }
        let before = db.spill_manager().total_bytes_spilled();
        let rows = query_rows(session.execute_params(sql, params).unwrap_or_else(|e| {
            panic!("[{graph_name} / {query_name} / {}] failed: {e}", mode.label)
        }));
        if mode.memory_limit_bytes.is_some() && db.spill_manager().total_bytes_spilled() > before {
            spilled_in_tight_mode = true;
        }
        assert_eq!(
            canonicalize_multiset(&rows),
            expected_canon,
            "[{graph_name} / {query_name} / {}] result mismatch!\ngot:      {rows:?}\nexpected: {expected:?}",
            mode.label
        );
        assert_eq!(
            db.memory_manager().used_bytes(),
            0,
            "[{graph_name} / {query_name} / {}] memory leak detected",
            mode.label
        );
        assert_eq!(
            db.spill_manager().active_file_count(),
            0,
            "[{graph_name} / {query_name} / {}] leaked spill files",
            mode.label
        );
    }
    spilled_in_tight_mode
}

fn i64_list_value(xs: &[i64]) -> Value {
    Value::List {
        elem: fdb::ScalarType::Int64,
        depth: std::num::NonZeroU8::new(1).unwrap(),
        values: xs.iter().copied().map(Value::Int64).collect(),
    }
}

/// Independent Rust oracle for W10 simple paths (multiset preserving parallel edges,
/// matching `UNION ALL` and `e.dst <> ALL (p.path) AND cardinality(p.path) <= max_len`).
fn oracle_w10_simple_paths(g: &Graph, src: i64, dst: i64, max_len: usize) -> Vec<Vec<Value>> {
    let mut out_edges: HashMap<i64, Vec<i64>> = HashMap::new();
    for &(u, v, _) in &g.edges {
        out_edges.entry(u).or_default().push(v);
    }
    let mut frontier: Vec<Vec<i64>> = vec![vec![src]];
    let mut all_paths: Vec<Vec<i64>> = vec![vec![src]];
    while !frontier.is_empty() {
        let mut next = Vec::new();
        for path in frontier {
            if path.len() > max_len {
                continue;
            }
            let last = *path.last().unwrap();
            if let Some(neighs) = out_edges.get(&last) {
                for &v in neighs {
                    if !path.contains(&v) {
                        let mut ext = path.clone();
                        ext.push(v);
                        all_paths.push(ext.clone());
                        next.push(ext);
                    }
                }
            }
        }
        frontier = next;
    }
    all_paths
        .into_iter()
        .filter(|p| *p.last().unwrap() == dst)
        .map(|p| vec![i64_list_value(&p)])
        .collect()
}

/// W10: Simple paths with cycle avoidance (`p.path || e.dst`, `e.dst <> ALL (p.path)`,
/// `cardinality(p.path) <= $3`) across all 8 topologies × 3 execution modes, plus the
/// `max_recursion_rows` guard on a dense bidirectional graph.
#[test]
fn w10_simple_paths_cycle_avoidance_and_row_limit() {
    use fdb::{Error, RecursionLimitKind};

    const W10_SQL: &str = r#"
        WITH RECURSIVE paths(last, path) AS (
            SELECT CAST($1 AS BIGINT), ARRAY[CAST($1 AS BIGINT)]
            UNION ALL
            SELECT e.dst, p.path || e.dst
            FROM paths p JOIN edges e ON e.src = p.last
            WHERE e.dst <> ALL (p.path) AND cardinality(p.path) <= $3
        )
        SELECT path FROM paths WHERE last = $2
    "#;

    let mut any_spilled = false;
    for graph in standard_graphs() {
        let (_dir, db) = open_recursive_graph_db(&graph, "w10");
        let queries: Vec<(i64, i64, i64)> = match graph.name.as_str() {
            "path_16" => vec![(0, 5, 5)],
            "cycle_12" => vec![(0, 4, 5), (0, 0, 4)],
            "star_15" => vec![(0, 7, 3)],
            "grid_4x5" => vec![(0, 7, 5)],
            "complete_K10" => vec![(0, 5, 5)],
            "disconnected_union" => vec![(0, 2, 4), (10, 13, 4), (0, 30, 4), (40, 40, 3)],
            "erdos_renyi_28_0.22" => vec![(0, 5, 3)],
            "rmat_s5_ef8" => vec![(0, 1, 2)],
            other => panic!("unexpected graph topology: {other}"),
        };
        for (src, dst, max_len) in queries {
            let expected = oracle_w10_simple_paths(&graph, src, dst, max_len as usize);
            let params = [Value::Int64(src), Value::Int64(dst), Value::Int64(max_len)];
            let spilled = run_query_matrix_params(
                &db,
                &graph.name,
                &format!("w10_{src}_to_{dst}_max{max_len}"),
                W10_SQL,
                &params,
                &expected,
            );
            any_spilled |= spilled;
        }
    }
    assert!(
        any_spilled,
        "expected tight-memory W10 execution to spill on at least one dense topology"
    );

    // Dense bidirectional K_7: verify `max_recursion_rows` trips cleanly with zero leaks.
    let mut bidir_edges = Vec::new();
    for u in 0..7i64 {
        for v in 0..7i64 {
            if u != v {
                bidir_edges.push((u, v, 1.0));
            }
        }
    }
    let k7 = Graph {
        name: "bidir_K7".into(),
        nodes: (0..7).collect(),
        edges: bidir_edges,
    };
    let (_dir, db) = open_recursive_graph_db(&k7, "w10_limit");
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute("SET max_recursion_rows = 100").unwrap();
    let err = s
        .execute_params(
            W10_SQL,
            &[Value::Int64(0), Value::Int64(6), Value::Int64(6)],
        )
        .unwrap_err();
    assert!(
        matches!(
            err,
            Error::RecursionLimitExceeded {
                kind: RecursionLimitKind::Rows,
                ..
            }
        ),
        "expected RecursionLimitExceeded(Rows), got {err:?}"
    );
    assert_eq!(db.memory_manager().used_bytes(), 0);
    assert_eq!(db.spill_manager().active_file_count(), 0);
}

/// Rust reference oracle for W13a (Adamic–Adar, spec §10.1 verbatim: `ue` retains self-loops
/// as deduplicated `(src, dst) UNION (dst, src)`).
fn oracle_w13_adamic_adar(g: &Graph, k: usize) -> BTreeMap<i64, BTreeMap<i64, f64>> {
    let mut ue: BTreeSet<(i64, i64)> = BTreeSet::new();
    for &(u, v, _) in &g.edges {
        ue.insert((u, v));
        ue.insert((v, u));
    }
    let mut deg: BTreeMap<i64, usize> = BTreeMap::new();
    let mut by_first: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
    let mut by_second: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
    for &(a, b) in &ue {
        *deg.entry(a).or_default() += 1;
        by_first.entry(a).or_default().push(b);
        by_second.entry(b).or_default().push(a);
    }
    let mut all_scores: BTreeMap<i64, BTreeMap<i64, f64>> = BTreeMap::new();
    for &u in &g.nodes {
        let mut scores: BTreeMap<i64, f64> = BTreeMap::new();
        if let Some(zs) = by_first.get(&u) {
            for &z in zs {
                let dz = deg[&z];
                if dz > 1
                    && let Some(ys) = by_second.get(&z)
                {
                    let contrib = 1.0 / (dz as f64).ln();
                    for &y in ys {
                        if y != u {
                            *scores.entry(y).or_insert(0.0) += contrib;
                        }
                    }
                }
            }
        }
        let _ = k; // full map returned so near-tie verification can check cutoff exactness
        all_scores.insert(u, scores);
    }
    all_scores
}

/// Rust reference oracle for W13b (Jaccard top-k over simple undirected edges).
fn oracle_w13_jaccard_top_k(g: &Graph, k: usize) -> Vec<Vec<Value>> {
    let adj = adjacency(g);
    let mut out = Vec::new();
    for &u in &g.nodes {
        let nu = &adj[&u];
        if nu.is_empty() {
            continue;
        }
        let du = nu.len() as i64;
        let mut cands: Vec<(i64, f64)> = Vec::new();
        for &v in &g.nodes {
            if v == u {
                continue;
            }
            let nv = &adj[&v];
            let common = nu.intersection(nv).count() as i64;
            if common > 0 {
                let score = (common as f64) / ((du + nv.len() as i64 - common) as f64);
                cands.push((v, score));
            }
        }
        cands.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        for (v, score) in cands.into_iter().take(k) {
            out.push(vec![
                Value::Int64(u),
                Value::Int64(v),
                Value::Float64(score),
            ]);
        }
    }
    out
}

/// W13: Top-k Adamic–Adar (verbatim spec query) and top-k Jaccard similarity neighbors
/// per vertex via `CROSS JOIN LATERAL (... ORDER BY ... LIMIT k)` across all 8 topologies × 3 modes.
#[test]
fn w13_adamic_adar_and_jaccard_top_k_lateral() {
    const W13_ADAMIC_ADAR_SQL: &str = r#"
        WITH ue(a, b) AS (SELECT src, dst FROM edges UNION SELECT dst, src FROM edges),
             deg AS (SELECT a AS v, COUNT(*) AS d FROM ue GROUP BY a)
        SELECT n.id, t.v, t.score
        FROM nodes n
        CROSS JOIN LATERAL (
            SELECT y.a AS v, SUM(1.0 / LN(dz.d)) AS score
            FROM ue x
            JOIN ue y ON y.b = x.b AND y.a <> n.id
            JOIN deg dz ON dz.v = x.b AND dz.d > 1
            WHERE x.a = n.id
            GROUP BY y.a
            ORDER BY score DESC, y.a
            LIMIT 10
        ) t
    "#;

    const W13_JACCARD_SQL: &str = r#"
        WITH ue(a, b) AS (
            SELECT src, dst FROM edges WHERE src <> dst
            UNION
            SELECT dst, src FROM edges WHERE src <> dst
        ),
        deg AS (SELECT a AS v, COUNT(*) AS d FROM ue GROUP BY a)
        SELECT n.id, t.v, t.score
        FROM nodes n
        JOIN deg dn ON dn.v = n.id
        CROSS JOIN LATERAL (
            SELECT y.a AS v,
                   CAST(COUNT(*) AS DOUBLE) / (dn.d + dy.d - COUNT(*)) AS score
            FROM ue x
            JOIN ue y ON y.b = x.b AND y.a <> n.id
            JOIN deg dy ON dy.v = y.a
            WHERE x.a = n.id
            GROUP BY y.a, dy.d
            ORDER BY score DESC, y.a
            LIMIT 5
        ) t
    "#;

    let mut any_spilled = false;
    for graph in standard_graphs() {
        let (_dir, db) = open_recursive_graph_db(&graph, "w13");

        // W13a: Adamic–Adar top-10 (verify per-node scores within 1e-9 + valid top-10 ranking).
        let aa_full = oracle_w13_adamic_adar(&graph, 10);
        for mode in EXEC_MATRIX {
            let mut session = SqlSession::new(Arc::clone(&db));
            session
                .execute(&format!("SET worker_threads = {}", mode.worker_threads))
                .unwrap();
            if let Some(mem) = mode.memory_limit_bytes {
                session
                    .execute(&format!("SET statement_memory_limit_bytes = {mem}"))
                    .unwrap();
            }
            let before = db.spill_manager().total_bytes_spilled();
            let rows = query_rows(session.execute(W13_ADAMIC_ADAR_SQL).unwrap_or_else(|e| {
                panic!(
                    "[{} / w13_adamic_adar / {}] failed: {e}",
                    graph.name, mode.label
                )
            }));
            if mode.memory_limit_bytes.is_some()
                && db.spill_manager().total_bytes_spilled() > before
            {
                any_spilled = true;
            }

            let mut by_u: BTreeMap<i64, Vec<(i64, f64)>> = BTreeMap::new();
            for row in &rows {
                let [Value::Int64(u), Value::Int64(v), Value::Float64(score)] = row.as_slice()
                else {
                    panic!("unexpected W13a row shape: {row:?}");
                };
                by_u.entry(*u).or_default().push((*v, *score));
            }
            for (&u, full_map) in &aa_full {
                let expected_len = full_map.len().min(10);
                let got = by_u.get(&u).map_or(&[][..], Vec::as_slice);
                assert_eq!(
                    got.len(),
                    expected_len,
                    "[{} / w13_adamic_adar / {}] vertex {u} count mismatch",
                    graph.name,
                    mode.label
                );
                if expected_len == 0 {
                    continue;
                }
                let mut sorted_full: Vec<(i64, f64)> =
                    full_map.iter().map(|(&v, &s)| (v, s)).collect();
                sorted_full.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                let cutoff_score = sorted_full[expected_len - 1].1;
                let mut seen_vs = HashSet::new();
                for &(v, score) in got {
                    assert!(seen_vs.insert(v), "duplicate neighbor {v} for vertex {u}");
                    let exp_score = full_map[&v];
                    assert!(
                        (score - exp_score).abs() <= 1e-9,
                        "[{} / w13_adamic_adar / {}] ({u}, {v}) expected {exp_score} got {score}",
                        graph.name,
                        mode.label
                    );
                    assert!(
                        exp_score >= cutoff_score - 1e-9,
                        "[{} / w13_adamic_adar / {}] ({u}, {v}) score {exp_score} below top-10 cutoff {cutoff_score}",
                        graph.name,
                        mode.label
                    );
                }
                // Any candidate strictly above the cutoff (beyond 1e-9 float summation jitter) MUST be selected.
                for &(v, s) in &sorted_full {
                    if s > cutoff_score + 1e-9 {
                        assert!(
                            seen_vs.contains(&v),
                            "[{} / w13_adamic_adar / {}] vertex {u} missing strictly top-10 neighbor {v} (score {s} > cutoff {cutoff_score})",
                            graph.name,
                            mode.label
                        );
                    }
                }
            }
            assert_eq!(db.memory_manager().used_bytes(), 0);
            assert_eq!(db.spill_manager().active_file_count(), 0);
        }

        // W13b: Jaccard top-5 (exact bit-for-bit match against Rust oracle across all 3 modes).
        let expected_jaccard = oracle_w13_jaccard_top_k(&graph, 5);
        let spilled = run_query_matrix_params(
            &db,
            &graph.name,
            "w13_jaccard_top5",
            W13_JACCARD_SQL,
            &[],
            &expected_jaccard,
        );
        any_spilled |= spilled;
    }
    assert!(
        any_spilled,
        "expected tight-memory W13 execution to spill on at least one dense topology"
    );
}

/// Independent hash64 oracle using the documented XXH3-64 canonical binary encoding for `Int64` args.
fn oracle_hash64_i64s(vals: &[i64]) -> u64 {
    let mut buf = Vec::with_capacity(4 + vals.len() * 9);
    buf.extend_from_slice(&(vals.len() as u32).to_le_bytes());
    for &v in vals {
        buf.push(0x10);
        buf.extend_from_slice(&v.to_be_bytes());
    }
    fdb::exec::xxh3::xxh3_64(&buf)
}

fn oracle_w14_uniform_walks(
    g: &Graph,
    start_v: i64,
    seed: i64,
    num_walks: i64,
    max_steps: i64,
) -> Vec<Vec<Value>> {
    let mut adj: HashMap<i64, Vec<i64>> = HashMap::new();
    for &(u, v, _) in &g.edges {
        adj.entry(u).or_default().push(v);
    }
    let mut out = Vec::with_capacity(num_walks as usize);
    for walk_id in 1..=num_walks {
        let mut cur = start_v;
        let mut path = vec![cur];
        for step in 0..max_steps {
            let Some(neighs) = adj.get(&cur) else {
                break;
            };
            let next = neighs
                .iter()
                .copied()
                .min_by_key(|&dst| (oracle_hash64_i64s(&[seed, walk_id, step, dst]), dst))
                .unwrap();
            cur = next;
            path.push(cur);
        }
        out.push(vec![Value::Int64(walk_id), i64_list_value(&path)]);
    }
    out
}

fn oracle_w14_weighted_walks(
    g: &Graph,
    start_v: i64,
    seed: i64,
    num_walks: i64,
    max_steps: i64,
) -> Vec<Vec<Value>> {
    let mut adj: HashMap<i64, Vec<(i64, f64)>> = HashMap::new();
    for &(u, v, w) in &g.edges {
        adj.entry(u).or_default().push((v, w));
    }
    let mut out = Vec::with_capacity(num_walks as usize);
    for walk_id in 1..=num_walks {
        let mut cur = start_v;
        let mut path = vec![cur];
        for step in 0..max_steps {
            let Some(neighs) = adj.get(&cur) else {
                break;
            };
            let next = neighs
                .iter()
                .copied()
                .min_by(|&(d1, w1), &(d2, w2)| {
                    let s1 = (((oracle_hash64_i64s(&[seed, walk_id, step, d1]) as f64) + 0.5)
                        / 18_446_744_073_709_551_616.0)
                        .ln()
                        / w1;
                    let s2 = (((oracle_hash64_i64s(&[seed, walk_id, step, d2]) as f64) + 0.5)
                        / 18_446_744_073_709_551_616.0)
                        .ln()
                        / w2;
                    // ORDER BY score DESC, dst ASC
                    s2.total_cmp(&s1).then_with(|| d1.cmp(&d2))
                })
                .unwrap()
                .0;
            cur = next;
            path.push(cur);
        }
        out.push(vec![Value::Int64(walk_id), i64_list_value(&path)]);
    }
    out
}

/// W14: Reproducible uniform random walks (verbatim spec §10.1: 100 walks × 20 steps) AND
/// weighted Efraimidis–Spirakis random walks via `generate_series`, Mode F recursive
/// `CROSS JOIN LATERAL (... ORDER BY hash64(...) LIMIT 1)`, and `ARRAY_AGG(v ORDER BY step)`
/// across all 8 topologies × 3 execution modes.
#[test]
fn w14_reproducible_uniform_and_weighted_random_walks() {
    const W14_UNIFORM_SQL: &str = r#"
        WITH RECURSIVE walk(walk_id, step, v) AS (
            SELECT w, 0, CAST($1 AS BIGINT) FROM generate_series(1, 100) AS g(w)
            UNION ALL
            SELECT k.walk_id, k.step + 1, nxt.dst
            FROM walk k
            CROSS JOIN LATERAL (
                SELECT e.dst FROM edges e
                WHERE e.src = k.v
                ORDER BY hash64($2, k.walk_id, k.step, e.dst), e.dst
                LIMIT 1
            ) nxt
            WHERE k.step < 20
        )
        SELECT walk_id, ARRAY_AGG(v ORDER BY step) AS walk FROM walk GROUP BY walk_id
    "#;

    const W14_WEIGHTED_SQL: &str = r#"
        WITH RECURSIVE walk(walk_id, step, v) AS (
            SELECT w, 0, CAST($1 AS BIGINT) FROM generate_series(1, 40) AS g(w)
            UNION ALL
            SELECT k.walk_id, k.step + 1, nxt.dst
            FROM walk k
            CROSS JOIN LATERAL (
                SELECT e.dst FROM edges e
                WHERE e.src = k.v
                ORDER BY LN((CAST(hash64($2, k.walk_id, k.step, e.dst) AS DOUBLE) + 0.5) / 18446744073709551616.0) / e.w DESC, e.dst
                LIMIT 1
            ) nxt
            WHERE k.step < 12
        )
        SELECT walk_id, ARRAY_AGG(v ORDER BY step) AS walk FROM walk GROUP BY walk_id
    "#;

    let mut any_spilled = false;
    for mut graph in standard_graphs() {
        // Assign deterministic varied positive weights so the Efraimidis–Spirakis weighted walks
        // meaningfully differ from uniform walks on branching vertices.
        for (idx, edge) in graph.edges.iter_mut().enumerate() {
            edge.2 = 0.25 + ((idx * 7 + (edge.1 as usize) * 3) % 10) as f64;
        }
        let (_dir, db) = open_recursive_graph_db(&graph, "w14");

        // Uniform 100 walks × 20 steps (exact bit-for-bit match against Rust oracle).
        let expected_uniform = oracle_w14_uniform_walks(&graph, 0, 42, 100, 20);
        let spilled_u = run_query_matrix_params(
            &db,
            &graph.name,
            "w14_uniform_seed42",
            W14_UNIFORM_SQL,
            &[Value::Int64(0), Value::Int64(42)],
            &expected_uniform,
        );
        any_spilled |= spilled_u;

        // Weighted Efraimidis–Spirakis 40 walks × 12 steps (exact bit-for-bit match against Rust oracle).
        let expected_weighted = oracle_w14_weighted_walks(&graph, 0, 1337, 40, 12);
        let spilled_w = run_query_matrix_params(
            &db,
            &graph.name,
            "w14_weighted_seed1337",
            W14_WEIGHTED_SQL,
            &[Value::Int64(0), Value::Int64(1337)],
            &expected_weighted,
        );
        any_spilled |= spilled_w;

        // Verify seed sensitivity on branching graphs (different seed -> different walk set).
        if matches!(
            graph.name.as_str(),
            "star_15" | "complete_K10" | "erdos_renyi_28_0.22" | "rmat_s5_ef8"
        ) {
            let expected_seed99 = oracle_w14_uniform_walks(&graph, 0, 99, 100, 20);
            assert_ne!(expected_uniform, expected_seed99);
            let mut s = SqlSession::new(Arc::clone(&db));
            let rows99 = query_rows(
                s.execute_params(W14_UNIFORM_SQL, &[Value::Int64(0), Value::Int64(99)])
                    .unwrap(),
            );
            assert_eq!(
                canonicalize_multiset(&rows99),
                canonicalize_multiset(&expected_seed99)
            );
            assert_eq!(db.memory_manager().used_bytes(), 0);
            assert_eq!(db.spill_manager().active_file_count(), 0);
        }
    }
    assert!(
        any_spilled,
        "expected tight-memory W14 execution to spill on at least one topology"
    );
}

#[test]
fn w16_prepared_client_pagerank_over_temporary_tables() {
    for g in standard_graphs() {
        let (_dir, db) = open_recursive_graph_db(&g, "w16");
        let n = g.nodes.len() as f64;
        let mut degree = HashMap::new();
        for &(src, _, _) in &g.edges {
            *degree.entry(src).or_insert(0usize) += 1;
        }
        for mode in EXEC_MATRIX {
            let mut s = SqlSession::new(db.clone());
            s.execute(&format!("SET worker_threads = {}", mode.worker_threads))
                .unwrap();
            if let Some(mem) = mode.memory_limit_bytes {
                s.execute(&format!("SET statement_memory_limit_bytes = {mem}"))
                    .unwrap();
            }
            s.execute_batch("CREATE TEMP TABLE rank_cur AS SELECT id AS v, 1.0 / (SELECT COUNT(*) FROM nodes) AS r FROM nodes;
                CREATE TEMP TABLE rank_next (v BIGINT PRIMARY KEY, r DOUBLE)").unwrap();
            let clear = s.prepare("TRUNCATE rank_next").unwrap();
            let step=s.prepare("INSERT INTO rank_next
                WITH outdeg AS (SELECT src, COUNT(*) AS deg FROM edges GROUP BY src),
                dang AS (SELECT COALESCE(SUM(x.r),0.0) AS mass FROM rank_cur x LEFT JOIN outdeg o ON x.v=o.src WHERE o.src IS NULL),
                incoming AS (SELECT e.dst AS v,SUM(x.r/o.deg) AS score FROM rank_cur x JOIN edges e ON e.src=x.v JOIN outdeg o ON o.src=x.v GROUP BY e.dst)
                SELECT c.v,(0.15+0.85*d.mass)/(SELECT COUNT(*) FROM nodes)+0.85*COALESCE(i.score,0.0)
                FROM rank_cur c CROSS JOIN dang d LEFT JOIN incoming i ON c.v=i.v").unwrap();
            let diff = s
                .prepare(
                    "SELECT SUM(ABS(n.r-c.r)) FROM rank_next n FULL JOIN rank_cur c ON c.v=n.v",
                )
                .unwrap();
            let update = s
                .prepare("UPDATE rank_cur SET r=n.r FROM rank_next n WHERE n.v=rank_cur.v")
                .unwrap();
            let mut rank: BTreeMap<_, _> = g.nodes.iter().map(|&v| (v, 1.0 / n)).collect();
            let before = db.spill_manager().total_bytes_spilled();
            for _ in 0..50 {
                let dangling: f64 = rank
                    .iter()
                    .filter(|(v, _)| !degree.contains_key(v))
                    .map(|(_, x)| *x)
                    .sum();
                let mut next: BTreeMap<_, _> = g
                    .nodes
                    .iter()
                    .map(|&v| (v, (0.15 + 0.85 * dangling) / n))
                    .collect();
                for &(u, v, _) in &g.edges {
                    *next.get_mut(&v).unwrap() += 0.85 * rank[&u] / degree[&u] as f64;
                }
                let expected: f64 = next.iter().map(|(v, x)| (x - rank[v]).abs()).sum();
                s.execute_prepared(&clear, &[]).unwrap();
                s.execute_prepared(&step, &[]).unwrap();
                let Value::Float64(delta) =
                    query_rows(s.execute_prepared(&diff, &[]).unwrap())[0][0]
                else {
                    panic!()
                };
                assert!(
                    (expected - delta).abs() < 1e-9,
                    "{} {}: {expected} vs {delta}",
                    g.name,
                    mode.label
                );
                s.execute_prepared(&update, &[]).unwrap();
                rank = next;
                if delta <= 1e-9 {
                    break;
                }
            }
            if mode.memory_limit_bytes.is_some() {
                assert!(db.spill_manager().total_bytes_spilled() > before);
            }
            s.execute("ALTER TABLE rank_cur RENAME TO final_ranks")
                .unwrap();
            assert!(s.execute_prepared(&update, &[]).is_err());
            let actual = query_rows(s.execute("SELECT v,r FROM final_ranks ORDER BY v").unwrap());
            assert_eq!(actual.len(), rank.len());
            for (row, (v, r)) in actual.iter().zip(rank) {
                assert_eq!(row[0], Value::Int64(v));
                assert!(matches!(row[1],Value::Float64(x) if (x-r).abs()<1e-9));
            }
            drop(s);
            assert_eq!(db.memory_manager().used_bytes(), 0);
            assert_eq!(db.spill_manager().active_file_count(), 0);
            assert_eq!(db.spill_manager().active_spill_bytes(), 0);
        }
    }
}

/// Complete binary tree with `2^depth - 1` vertices and edges `i -> 2i+1`, `i -> 2i+2`.
fn gen_binary_tree(depth: u32) -> Graph {
    let n = (1i64 << depth) - 1;
    let nodes: Vec<i64> = (0..n).collect();
    let edges = (0..n)
        .flat_map(|i| [2 * i + 1, 2 * i + 2].map(|c| (i, c, 1.0)))
        .filter(|&(_, c, _)| c < n)
        .collect();
    Graph {
        name: format!("binary_tree_{depth}"),
        nodes,
        edges,
    }
}

/// Run `sql` under `recursive_lazy_build_threshold = theta` and return its rows with the
/// statement's `(recursive_inlj_rounds, recursive_hash_rounds, hash builds)`.
fn run_adaptive(s: &mut SqlSession, theta: &str, sql: &str) -> (Vec<Vec<Value>>, u64, u64, u64) {
    s.execute(&format!("SET recursive_lazy_build_threshold = {theta}"))
        .unwrap();
    let rows = query_rows(
        s.execute(sql)
            .unwrap_or_else(|e| panic!("θ={theta}: {sql}: {e}")),
    );
    let st = s.last_exec_stats();
    (
        rows,
        st.recursive_inlj_rounds,
        st.recursive_hash_rounds,
        st.ram_hash_builds + st.grace_hash_builds,
    )
}

#[test]
fn eng4_adaptive_frontier_expansion_switches_from_index_to_lazy_hash() {
    // 4095 vertices, 4094 edges: frontiers 1, 2, 4, ..., 2048 over 12 rounds. With the
    // default θ = 0.05 the cumulative frontier passes θ·|E| ≈ 205 after about 8 rounds.
    let graph = gen_binary_tree(12);
    let n = graph.nodes.len() as i64;
    let (_dir, db) = open_graph_db(&graph, "eng4");
    let mut s = SqlSession::new(Arc::clone(&db));
    let reach = "WITH RECURSIVE r(v) AS (SELECT 0 UNION
        SELECT e.dst FROM r JOIN edges e ON e.src = r.v) SELECT COUNT(*), SUM(v) FROM r";
    let expected = vec![ints(&[n, n * (n - 1) / 2])];

    // Index probes while the frontier is small, then one lazily built hash table.
    let (rows, inlj, hash, builds) = run_adaptive(&mut s, "0.05", reach);
    assert_eq!(rows, expected);
    // Cumulative frontiers 1, 3, ..., 127 stay within θ·|E|; 255 does not (|E| is estimated).
    assert!((6..=8).contains(&inlj), "inlj={inlj} hash={hash}");
    assert_eq!(inlj + hash, 12, "one mode per nonempty round");
    assert_eq!(
        builds, 1,
        "the hoisted hash table is built once, at the switch"
    );

    // θ = 1.0 always probes and never builds; θ = 0.0 always hashes.
    assert_eq!(
        run_adaptive(&mut s, "1.0", reach),
        (expected.clone(), 12, 0, 0)
    );
    assert_eq!(
        run_adaptive(&mut s, "0.0", reach),
        (expected.clone(), 0, 12, 1)
    );

    // A small traversal never builds the table: vertex 2046 reaches itself and two leaves.
    let small = "WITH RECURSIVE r(v) AS (SELECT 2046 UNION
        SELECT e.dst FROM r JOIN edges e ON e.src = r.v) SELECT v FROM r ORDER BY v";
    assert_eq!(
        run_adaptive(&mut s, "0.05", small),
        (vec![ints(&[2046]), ints(&[4093]), ints(&[4094])], 2, 0, 0)
    );

    // The plan carries both templates and no outer spool of `edges`.
    s.execute("RESET recursive_lazy_build_threshold").unwrap();
    let plan = format!(
        "{:?}",
        query_rows(s.execute(&format!("EXPLAIN {reach}")).unwrap())
    );
    assert!(plan.contains("AdaptiveIndexVariant"), "{plan}");
    assert!(plan.contains("IndexNestedLoopJoin"), "{plan}");
    assert!(!plan.contains("recursive_cap"), "{plan}");

    // Mutual recursion (two adaptive variants) and Mode I keyed BFS agree in every mode.
    let mutual = "WITH RECURSIVE
        even(v) AS (SELECT 0 UNION SELECT e.dst FROM odd o JOIN edges e ON e.src = o.v),
        odd(v) AS (SELECT e.dst FROM even x JOIN edges e ON e.src = x.v)
        SELECT (SELECT COUNT(*) FROM even), (SELECT COUNT(*) FROM odd)";
    let keyed = "WITH RECURSIVE bfs(v, d) USING KEY (v) AS (SELECT 0, 0 UNION
        SELECT e.dst, MIN(b.d) + 1 FROM bfs b JOIN edges e ON e.src = b.v
        WHERE NOT EXISTS (SELECT 1 FROM recurring.bfs s WHERE s.v = e.dst)
        GROUP BY e.dst) SELECT MAX(d), COUNT(*) FROM bfs";
    for (sql, expected) in [
        (mutual, vec![ints(&[1365, 2730])]),
        (keyed, vec![ints(&[11, n])]),
    ] {
        for theta in ["0.0", "0.05", "1.0"] {
            let (rows, inlj, hash, builds) = run_adaptive(&mut s, theta, sql);
            assert_eq!(rows, expected, "θ={theta}: {sql}");
            // Variants hashing the same table share one build.
            assert_eq!(builds, u64::from(hash > 0), "θ={theta}: {sql}");
            match theta {
                "0.0" => assert!(inlj == 0 && hash > 0, "θ={theta}: {inlj} {hash}"),
                "1.0" => assert!(inlj > 0 && hash == 0, "θ={theta}: {inlj} {hash}"),
                _ => assert!(inlj > 0, "θ={theta}: {inlj} {hash}"),
            }
        }
    }
    assert_eq!(db.memory_manager().used_bytes(), 0);
    assert_eq!(db.spill_manager().active_file_count(), 0);
}

#[test]
fn eng4_index_probes_respect_snapshots_and_dropped_indexes() {
    let graph = gen_binary_tree(6);
    let n = graph.nodes.len() as i64;
    let (_dir, db) = open_graph_db(&graph, "eng4_mvcc");
    let mut s = SqlSession::new(Arc::clone(&db));
    let mut other = SqlSession::new(Arc::clone(&db));
    let reach = "WITH RECURSIVE r(v) AS (SELECT 0 UNION
        SELECT e.dst FROM r JOIN edges e ON e.src = r.v) SELECT COUNT(*) FROM r";
    s.execute("SET recursive_lazy_build_threshold = 1.0")
        .unwrap();

    // Index probes see the transaction's own writes and not another's uncommitted ones.
    other.execute("BEGIN").unwrap();
    other
        .execute(&format!("INSERT INTO edges VALUES ({}, 1000, 1.0)", n - 1))
        .unwrap();
    s.execute("BEGIN").unwrap();
    s.execute(&format!("INSERT INTO edges VALUES ({}, 2000, 1.0)", n - 2))
        .unwrap();
    assert_eq!(query_rows(s.execute(reach).unwrap()), vec![ints(&[n + 1])]);
    assert!(s.last_exec_stats().recursive_inlj_rounds > 0);
    s.execute("ROLLBACK").unwrap();
    other.execute("ROLLBACK").unwrap();
    assert_eq!(query_rows(s.execute(reach).unwrap()), vec![ints(&[n])]);

    // θ is read at run time, so a prepared plan follows it. Dropping the probed index
    // invalidates the plan; the replanned statement keeps only the hash template.
    let stmt = s.prepare(reach).unwrap();
    assert_eq!(
        query_rows(s.execute_prepared(&stmt, &[]).unwrap()),
        vec![ints(&[n])]
    );
    assert_eq!(s.last_exec_stats().recursive_hash_rounds, 0);
    s.execute("SET recursive_lazy_build_threshold = 0.0")
        .unwrap();
    assert_eq!(
        query_rows(s.execute_prepared(&stmt, &[]).unwrap()),
        vec![ints(&[n])]
    );
    assert_eq!(s.last_exec_stats().recursive_inlj_rounds, 0);
    s.execute("SET recursive_lazy_build_threshold = 1.0")
        .unwrap();
    s.execute("DROP INDEX edges_src").unwrap();
    assert_eq!(
        query_rows(s.execute_prepared(&stmt, &[]).unwrap()),
        vec![ints(&[n])]
    );
    let st = s.last_exec_stats();
    assert_eq!((st.recursive_inlj_rounds, st.recursive_hash_rounds), (0, 0));

    // Indexed temporary tables take the same path.
    s.execute("CREATE TEMP TABLE tedges (src BIGINT, dst BIGINT)")
        .unwrap();
    s.execute("INSERT INTO tedges SELECT src, dst FROM edges")
        .unwrap();
    s.execute("CREATE INDEX tedges_src ON tedges (src)")
        .unwrap();
    let temp = reach.replace("edges e", "tedges e");
    assert_eq!(query_rows(s.execute(&temp).unwrap()), vec![ints(&[n])]);
    assert!(s.last_exec_stats().recursive_inlj_rounds > 0);
    // The session's temporary store holds its own pages until the session ends.
    drop((s, other));
    assert_eq!(db.memory_manager().used_bytes(), 0);
}

// ---------------------------------------------------------------------------------------
// Phase G5: X1 (path doubling), X2 (odd/even mutual recursion), X3 (CYCLE), ENG-10
// ---------------------------------------------------------------------------------------

/// Pairs `(a, b)` joined by a directed walk of at least one edge.
fn oracle_transitive_closure(g: &Graph) -> BTreeSet<(i64, i64)> {
    let mut out_adj: BTreeMap<i64, BTreeSet<i64>> = BTreeMap::new();
    for &(a, b, _) in &g.edges {
        out_adj.entry(a).or_default().insert(b);
    }
    let mut pairs = BTreeSet::new();
    for &src in &g.nodes {
        let mut seen = BTreeSet::new();
        let mut work: Vec<i64> = out_adj.get(&src).into_iter().flatten().copied().collect();
        while let Some(v) = work.pop() {
            if seen.insert(v) {
                work.extend(out_adj.get(&v).into_iter().flatten().copied());
            }
        }
        pairs.extend(seen.into_iter().map(|v| (src, v)));
    }
    pairs
}

const X1_TC: &str = "WITH RECURSIVE tc(a, b) AS (
    SELECT src, dst FROM edges
    UNION
    SELECT x.a, y.b FROM tc x JOIN tc y ON x.b = y.a
) SELECT a, b FROM tc";

#[test]
fn x1_transitive_closure_by_path_doubling() {
    for graph in standard_graphs() {
        let (_dir, db) = open_recursive_graph_db(&graph, "x1");
        let expected: Vec<Vec<Value>> = oracle_transitive_closure(&graph)
            .into_iter()
            .map(|(a, b)| ints(&[a, b]))
            .collect();
        run_query_matrix(&db, &graph.name, "X1", X1_TC, &expected);
        let mut s = SqlSession::new(Arc::clone(&db));
        let count = query_rows(
            s.execute(
                "WITH RECURSIVE tc(a, b) AS (SELECT src, dst FROM edges UNION
                SELECT x.a, y.b FROM tc x JOIN tc y ON x.b = y.a) SELECT COUNT(*) FROM tc",
            )
            .unwrap(),
        );
        assert_eq!(
            count,
            vec![ints(&[expected.len() as i64])],
            "{}",
            graph.name
        );
    }

    // Path doubling needs O(log diameter) rounds: walks of length up to 2^r exist after
    // round r, so a 255-edge path closes in 9 rounds (8 productive and a last, empty one),
    // where linear recursion takes 255.
    let graph = gen_path(256);
    let (_dir, db) = open_graph_db(&graph, "x1_rounds");
    let mut s = SqlSession::new(Arc::clone(&db));
    let rows = query_rows(
        s.execute(
            "WITH RECURSIVE tc(a, b) AS (SELECT src, dst FROM edges UNION
            SELECT x.a, y.b FROM tc x JOIN tc y ON x.b = y.a) SELECT COUNT(*) FROM tc",
        )
        .unwrap(),
    );
    assert_eq!(rows, vec![ints(&[256 * 255 / 2])]);
    let st = s.last_exec_stats();
    assert_eq!(st.recursive_rounds, 9, "{st:?}");
    assert_eq!(st.recursive_frontier_rows, 256 * 255 / 2, "{st:?}");
    // Rejected forms: non-linear UNION ALL.
    let err = s
        .execute(
            "WITH RECURSIVE tc(a, b) AS (SELECT src, dst FROM edges UNION ALL
            SELECT x.a, y.b FROM tc x JOIN tc y ON x.b = y.a) SELECT COUNT(*) FROM tc",
        )
        .unwrap_err();
    assert!(err.to_string().contains("UNION ALL"), "{err}");
}

/// Vertices reachable from `source` by an undirected walk of even and of odd length.
fn oracle_even_odd(g: &Graph, source: i64) -> (BTreeSet<i64>, BTreeSet<i64>) {
    let mut adj: BTreeMap<i64, BTreeSet<i64>> = BTreeMap::new();
    for &(a, b, _) in &g.edges {
        adj.entry(a).or_default().insert(b);
        adj.entry(b).or_default().insert(a);
    }
    let mut seen = BTreeSet::from([(source, 0u8)]);
    let mut work = vec![(source, 0u8)];
    while let Some((v, parity)) = work.pop() {
        for &u in adj.get(&v).into_iter().flatten() {
            if seen.insert((u, 1 - parity)) {
                work.push((u, 1 - parity));
            }
        }
    }
    let side = |p| seen.iter().filter(|s| s.1 == p).map(|s| s.0).collect();
    (side(0), side(1))
}

const X2_MEMBERS: &str = "WITH RECURSIVE
    ue(a, b) AS (SELECT src, dst FROM edges UNION SELECT dst, src FROM edges),
    even(v) AS (
        SELECT CAST($1 AS BIGINT)
        UNION
        SELECT u.b FROM odd o JOIN ue u ON u.a = o.v
    ),
    odd(v) AS (
        SELECT u.b FROM even x JOIN ue u ON u.a = x.v
    )";

#[test]
fn x2_bipartiteness_by_odd_even_mutual_recursion() {
    for graph in standard_graphs() {
        let (_dir, db) = open_recursive_graph_db(&graph, "x2");
        let (even, odd) = oracle_even_odd(&graph, 0);
        let members: Vec<Vec<Value>> = even
            .iter()
            .map(|&v| vec![Value::VarChar("even".into()), Value::Int64(v)])
            .chain(
                odd.iter()
                    .map(|&v| vec![Value::VarChar("odd".into()), Value::Int64(v)]),
            )
            .collect();
        let sides =
            format!("{X2_MEMBERS} SELECT 'even', v FROM even UNION ALL SELECT 'odd', v FROM odd");
        run_query_matrix_params(&db, &graph.name, "X2 sides", &sides, &ints(&[0]), &members);
        let not_bipartite = even.intersection(&odd).next().is_some();
        let verdict = format!(
            "{X2_MEMBERS} SELECT EXISTS (SELECT 1 FROM even JOIN odd ON even.v = odd.v) AS not_bipartite"
        );
        run_query_matrix_params(
            &db,
            &graph.name,
            "X2",
            &verdict,
            &ints(&[0]),
            &[vec![Value::Bool(not_bipartite)]],
        );
    }
    // Even cycles and grids are bipartite; odd cycles and triangles are not.
    for (graph, expected) in [
        (gen_cycle(12), false),
        (gen_grid_2d(4, 5), false),
        (gen_cycle(11), true),
        (gen_complete(10), true),
    ] {
        let (_dir, db) = open_graph_db(&graph, "x2_verdict");
        let mut s = SqlSession::new(Arc::clone(&db));
        let rows = query_rows(
            s.execute_params(
                &format!(
                    "{X2_MEMBERS} SELECT EXISTS (SELECT 1 FROM even JOIN odd ON even.v = odd.v)"
                ),
                &ints(&[0]),
            )
            .unwrap(),
        );
        assert_eq!(rows, vec![vec![Value::Bool(expected)]], "{}", graph.name);
    }
}

/// Walks from `source` of at most `max_depth` edges following each parallel edge, under
/// `CYCLE v SET is_cycle USING path`: a walk revisiting a vertex is emitted once, flagged,
/// and not extended.
fn oracle_x3_cycle(g: &Graph, source: i64, max_depth: i64) -> Vec<Vec<Value>> {
    let mut out = Vec::new();
    let mut work = vec![vec![source]];
    while let Some(path) = work.pop() {
        let v = *path.last().unwrap();
        let depth = path.len() as i64 - 1;
        let is_cycle = path[..path.len() - 1].contains(&v);
        out.push(vec![
            Value::Int64(v),
            Value::Int64(depth),
            Value::Bool(is_cycle),
            i64_list_value(&path),
        ]);
        if is_cycle || depth >= max_depth {
            continue;
        }
        for &(a, b, _) in &g.edges {
            if a == v {
                let mut next = path.clone();
                next.push(b);
                work.push(next);
            }
        }
    }
    out
}

#[test]
fn x3_cycle_detection_with_cycle_clause() {
    let sql = "WITH RECURSIVE p(v, depth) AS (
        SELECT CAST($1 AS BIGINT), 0
        UNION ALL
        SELECT e.dst, p.depth + 1 FROM p JOIN edges e ON e.src = p.v WHERE p.depth < 4
    ) CYCLE v SET is_cycle USING path
    SELECT v, depth, is_cycle, path FROM p";
    for graph in standard_graphs() {
        let (_dir, db) = open_recursive_graph_db(&graph, "x3");
        let expected = oracle_x3_cycle(&graph, 0, 4);
        run_query_matrix_params(&db, &graph.name, "X3", sql, &ints(&[0]), &expected);
    }

    // Unbounded depth terminates on its own on cyclic graphs: every walk ends at a repeat.
    let graph = gen_cycle(12);
    let (_dir, db) = open_graph_db(&graph, "x3_unbounded");
    let mut s = SqlSession::new(Arc::clone(&db));
    let rows = query_rows(
        s.execute(
            "WITH RECURSIVE p(v, depth) AS (
            SELECT CAST(0 AS BIGINT), 0 UNION ALL
            SELECT e.dst, p.depth + 1 FROM p JOIN edges e ON e.src = p.v
        ) CYCLE v SET is_cycle USING path SELECT path FROM p WHERE is_cycle",
        )
        .unwrap(),
    );
    let mut ring: Vec<i64> = (0..12).collect();
    ring.push(0);
    assert_eq!(rows, vec![vec![i64_list_value(&ring)]]);

    // Typed marks: `TO 'Y' DEFAULT 'N'` makes the flag a string.
    let rows = query_rows(
        s.execute(
            "WITH RECURSIVE p(v) AS (
            SELECT CAST(10 AS BIGINT) UNION ALL
            SELECT e.dst FROM p JOIN edges e ON e.src = p.v
        ) CYCLE v SET seen TO 'Y' DEFAULT 'N' USING route
        SELECT v, seen, cardinality(route) FROM p ORDER BY cardinality(route)",
        )
        .unwrap(),
    );
    assert_eq!(rows.len(), 13);
    assert_eq!(
        rows[0],
        vec![
            Value::Int64(10),
            Value::VarChar("N".into()),
            Value::Int64(1)
        ]
    );
    assert_eq!(
        rows[12],
        vec![
            Value::Int64(10),
            Value::VarChar("Y".into()),
            Value::Int64(13)
        ]
    );
    // `CYCLE` is Mode F only.
    let err = s
        .execute(
            "WITH RECURSIVE p(v) USING KEY (v) AS (SELECT CAST(0 AS BIGINT) UNION
            SELECT e.dst FROM p JOIN edges e ON e.src = p.v) CYCLE v SET c USING path
            SELECT * FROM p",
        )
        .unwrap_err();
    assert!(err.to_string().contains("CYCLE"), "{err}");
}

fn explain_text(s: &mut SqlSession, sql: &str) -> String {
    query_rows(s.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")))
        .into_iter()
        .map(|r| match &r[0] {
            Value::VarChar(line) => line.clone(),
            other => panic!("{other:?}"),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn eng10_explain_analyze_reports_per_round_recursion_statistics() {
    let graph = gen_binary_tree(12);
    let (_dir, db) = open_graph_db(&graph, "eng10");
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute("SET worker_threads = 1").unwrap();
    let reach = "WITH RECURSIVE r(v) AS (SELECT 0 UNION
        SELECT e.dst FROM r JOIN edges e ON e.src = r.v) SELECT COUNT(*) FROM r";

    // Frontiers 1, 2, 4, ..., 2048: 12 nonempty frontiers, 12 step rounds (the last one
    // finds nothing new). θ = 1 keeps every round on the index; θ = 0 hashes them all.
    s.execute("SET recursive_lazy_build_threshold = 1.0")
        .unwrap();
    let text = explain_text(&mut s, &format!("EXPLAIN ANALYZE {reach}"));
    assert!(
        text.contains(
            "Recursion: rounds=12, termination=fixpoint, invariant_builds=0, frontier first=1 last=2048 max=2048 total=4095, histogram=[1:1 2-8:3 9-64:3 65-512:3 513-4096:2]"
        ),
        "{text}"
    );
    assert!(
        text.contains("Adaptive: index_rounds=12, hash_rounds=0"),
        "{text}"
    );
    assert!(text.contains("(actual rows=4095,"), "{text}");
    assert!(text.contains("FinalPipeline: (actual rows=1,"), "{text}");
    assert!(text.contains("Execution: time="), "{text}");
    assert!(
        text.contains("Recursion totals: rounds=12, frontier_rows=4095, max_frontier=2048"),
        "{text}"
    );
    // The statement statistics carry the same counters.
    let st = s.last_exec_stats();
    assert_eq!(
        (
            st.recursive_rounds,
            st.recursive_frontier_rows,
            st.recursive_max_frontier_rows
        ),
        (12, 4095, 2048)
    );

    s.execute("SET recursive_lazy_build_threshold = 0.05")
        .unwrap();
    let text = explain_text(&mut s, &format!("EXPLAIN (ANALYZE) {reach}"));
    let adaptive = text
        .lines()
        .find(|l| l.contains("Adaptive:"))
        .unwrap_or_else(|| panic!("{text}"));
    assert!(adaptive.contains("switch_round="), "{text}");
    assert!(text.contains("invariant_builds=1,"), "{text}");

    // UNION ALL ends on an empty frontier; the hoisted `edges` hash build is counted once.
    s.execute("SET recursive_lazy_build_threshold = 0").unwrap();
    let text = explain_text(
        &mut s,
        "EXPLAIN ANALYZE WITH RECURSIVE r(v) AS (SELECT 0 UNION ALL
            SELECT e.dst FROM r JOIN edges e ON e.src = r.v) SELECT COUNT(*) FROM r",
    );
    assert!(
        text.contains("Recursion: rounds=12, termination=empty frontier, invariant_builds=1,"),
        "{text}"
    );
    // Mutual recursion reports one group.
    let text = explain_text(
        &mut s,
        "EXPLAIN ANALYZE WITH RECURSIVE
            even(v) AS (SELECT 0 UNION SELECT e.dst FROM odd o JOIN edges e ON e.src = o.v),
            odd(v) AS (SELECT e.dst FROM even x JOIN edges e ON e.src = x.v)
            SELECT COUNT(*) FROM even",
    );
    assert!(text.contains("members=[even(mode=UNION"), "{text}");
    assert!(text.contains("total=4095"), "{text}");

    // Plain EXPLAIN does not run the query; EXPLAIN ANALYZE of a write is refused.
    let plain = explain_text(&mut s, &format!("EXPLAIN {reach}"));
    assert!(!plain.contains("actual rows"), "{plain}");
    let err = s
        .execute("EXPLAIN ANALYZE INSERT INTO nodes VALUES (100000)")
        .unwrap_err();
    assert!(err.to_string().contains("EXPLAIN ANALYZE"), "{err}");
    assert_eq!(
        query_rows(
            s.execute("SELECT COUNT(*) FROM nodes WHERE id = 100000")
                .unwrap()
        ),
        vec![ints(&[0])]
    );

    // Spill bytes appear under a tight statement memory limit. With less than 300 KiB, it depends on
    // the sizes of the runs on disk whether there is room to merge the last ones.
    s.execute("SET statement_memory_limit_bytes = 524288")
        .unwrap();
    let text = explain_text(&mut s, &format!("EXPLAIN ANALYZE {X1_TC}"));
    let spilled = s.last_exec_stats().bytes_spilled;
    assert!(spilled > 0, "{text}");
    assert!(
        text.contains(&format!("spill={spilled} B, spill_files=")),
        "{text}"
    );
    assert_eq!(db.memory_manager().used_bytes(), 0);
    assert_eq!(db.spill_manager().active_file_count(), 0);
}

#[test]
fn eng10_stream_progress_reports_rounds_and_frontiers() {
    let graph = gen_path(3000);
    let (_dir, db) = open_graph_db(&graph, "eng10_progress");
    let s = SqlSession::new(Arc::clone(&db));
    let sql = "WITH RECURSIVE r(v) AS (SELECT 0 UNION
        SELECT e.dst FROM r JOIN edges e ON e.src = r.v) SELECT v FROM r";

    // A watcher thread reads the progress while the recursion runs inside
    // `execute_stream_params_with_token`, before the stream exists.
    let token = fdb::CancelToken::new();
    assert_eq!(token.progress(), None);
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let watcher = {
        let (token, done) = (token.clone(), Arc::clone(&done));
        std::thread::spawn(move || {
            let mut seen = Vec::new();
            while !done.load(Ordering::Acquire) {
                if let Some(p) = token.progress() {
                    seen.push(p.rounds_completed);
                }
                std::thread::yield_now();
            }
            seen
        })
    };
    let mut stream = s
        .execute_stream_params_with_token(sql, &[], token.clone())
        .unwrap();
    done.store(true, Ordering::Release);
    let seen = watcher.join().unwrap();
    assert!(seen.windows(2).all(|w| w[0] <= w[1]), "progress went back");
    let expected = fdb::RecursionProgress {
        cte_name: "r".into(),
        rounds_completed: 3000,
        current_frontier_rows: 0,
        cumulative_rows: 3000,
    };
    assert_eq!(stream.progress(), Some(expected.clone()));
    assert_eq!(token.progress(), Some(expected));
    let mut rows = 0;
    for b in stream.by_ref() {
        rows += b.unwrap().num_rows();
    }
    assert_eq!(rows, 3000);
    let st = stream.stats();
    assert_eq!(
        (st.recursive_rounds, st.recursive_frontier_rows),
        (3000, 3000)
    );
    drop(stream);

    // A stream without recursion reports none, and reusing the token resets it.
    let stream = s
        .execute_stream_params_with_token("SELECT COUNT(*) FROM edges", &[], token.clone())
        .unwrap();
    assert_eq!(stream.progress(), None);
    assert_eq!(token.progress(), None);
    drop(stream);
    assert_eq!(db.memory_manager().used_bytes(), 0);
}

// ---------------------------------------------------------------------------------------------
// Phase G6: worst-case optimal multiway joins (ENG-8) and bitset multi-source BFS (FN-4/AGG-4).
// ---------------------------------------------------------------------------------------------

/// Canonical undirected simple edges `a < b` (self-loops and duplicates removed).
const UE: &str = "ue AS (
    SELECT DISTINCT LEAST(src, dst) AS a, GREATEST(src, dst) AS b
    FROM edges WHERE src <> dst
)";

/// Number of canonical undirected edges of `graph`.
fn undirected_edge_count(graph: &Graph) -> i64 {
    adjacency(graph)
        .values()
        .map(|n| n.len() as i64)
        .sum::<i64>()
        / 2
}

/// 4-cycles of the simple undirected graph: each pair of opposite vertices `{a, c}` with
/// `k` common neighbours closes `k (k - 1) / 2` cycles, and every cycle has two such pairs.
fn oracle_four_cycles(graph: &Graph) -> i64 {
    let adj = adjacency(graph);
    let mut codegree: BTreeMap<(i64, i64), i64> = BTreeMap::new();
    for nbrs in adj.values() {
        let n: Vec<i64> = nbrs.iter().copied().collect();
        for i in 0..n.len() {
            for j in i + 1..n.len() {
                *codegree.entry((n[i], n[j])).or_default() += 1;
            }
        }
    }
    codegree.values().map(|k| k * (k - 1) / 2).sum::<i64>() / 2
}

/// 4-cliques of the simple undirected graph, each counted once (`a < b < c < d`).
fn oracle_four_cliques(graph: &Graph) -> i64 {
    let adj = adjacency(graph);
    let mut count = 0;
    for (&a, na) in &adj {
        for &b in na.range(a + 1..) {
            let common: Vec<i64> = na
                .range(b + 1..)
                .copied()
                .filter(|c| adj[&b].contains(c))
                .collect();
            for (i, &c) in common.iter().enumerate() {
                count += common[i + 1..]
                    .iter()
                    .filter(|d| adj[&c].contains(d))
                    .count() as i64;
            }
        }
    }
    count
}

/// Run `sql` (a single `COUNT(*)`) in a fresh session with `settings`, checking the count,
/// the plan shape, and that memory and spill files are released.
fn run_wcoj_count(
    db: &Arc<Database>,
    label: &str,
    settings: &[&str],
    sql: &str,
    expected: i64,
    input_rows: i64,
) -> fdb::ExecutionStats {
    let mut s = SqlSession::new(Arc::clone(db));
    for set in settings {
        s.execute(set).unwrap();
    }
    let plan = explain_text(&mut s, &format!("EXPLAIN {sql}"));
    assert!(
        plan.contains("MultiwayJoin"),
        "[{label}] no MultiwayJoin:\n{plan}"
    );
    let rows = query_rows(
        s.execute(sql)
            .unwrap_or_else(|e| panic!("[{label}] failed: {e}")),
    );
    assert_eq!(rows, vec![vec![Value::Int64(expected)]], "[{label}]");
    let stats = s.last_exec_stats();
    assert_eq!(stats.multiway_joins, 1, "[{label}] {stats:?}");
    let bound = 2 * (expected + input_rows) as u64;
    assert!(
        (expected as u64..=bound).contains(&stats.multiway_peak_rows),
        "[{label}] expected {expected}..={bound} peak intermediate rows, got {}",
        stats.multiway_peak_rows
    );
    assert_eq!(db.memory_manager().used_bytes(), 0, "[{label}] memory leak");
    assert_eq!(
        db.spill_manager().active_file_count(),
        0,
        "[{label}] spill leak"
    );
    stats
}

/// W9 (ENG-8 gate): on a skewed RMAT graph the triangle count plans a `MultiwayJoin` by cost
/// (default `multiway_join = auto`), agrees with the binary plan and the oracle, and its
/// largest intermediate result stays within `2 × (|output| + Σ|inputs|)`.
#[test]
fn w9_rmat_triangles_plan_worst_case_optimal_multiway_join() {
    let graph = gen_rmat(9, 12, 0x5EED_0009); // 512 vertices, 6,144 edges
    let (_dir, db) = open_graph_db(&graph, "w9_wcoj");
    let (expected, _) = oracle_w9_triangles_and_lcc(&graph);
    let edges = undirected_edge_count(&graph);
    assert!(expected > 0);
    let sql = format!(
        "WITH {UE} SELECT COUNT(*) FROM ue e1
         JOIN ue e2 ON e2.a = e1.b
         JOIN ue e3 ON e3.a = e1.a AND e3.b = e2.b"
    );
    for workers in [1, 4] {
        let stats = run_wcoj_count(
            &db,
            &format!("w9 workers={workers}"),
            &[&format!("SET worker_threads = {workers}")],
            &sql,
            expected,
            3 * edges,
        );
        assert_eq!(stats.multiway_partitions, 0, "fits in memory");
    }

    // Forced hash-partitioned spill gives the same count.
    let stats = run_wcoj_count(
        &db,
        "w9 spill",
        &[
            "SET worker_threads = 4",
            "SET statement_memory_limit_bytes = 131072",
        ],
        &sql,
        expected,
        3 * edges,
    );
    assert!(stats.multiway_partitions > 1, "{stats:?}");
    assert!(stats.bytes_spilled > 0, "{stats:?}");

    // The binary plan agrees, and `off` keeps it.
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute("SET multiway_join = off").unwrap();
    assert!(!explain_text(&mut s, &format!("EXPLAIN {sql}")).contains("MultiwayJoin"));
    assert_eq!(
        query_rows(s.execute(&sql).unwrap()),
        vec![vec![Value::Int64(expected)]]
    );
    assert_eq!(s.last_exec_stats().multiway_joins, 0);
}

/// X7: 4-cycle and 4-clique counts through `MultiwayJoin` (oriented with pushed variable
/// predicates), in RAM and forced hash-partitioned spill, with 1 and 4 workers.
#[test]
fn x7_four_cycles_and_four_cliques_with_multiway_join() {
    let four_cycles = format!(
        "WITH {UE}, und AS (SELECT a AS u, b AS v FROM ue UNION ALL SELECT b, a FROM ue)
         SELECT COUNT(*) FROM und e1
         JOIN und e2 ON e2.u = e1.v
         JOIN und e3 ON e3.u = e2.v
         JOIN und e4 ON e4.u = e3.v AND e4.v = e1.u
         WHERE e1.u < e1.v AND e1.u < e2.v AND e1.u < e3.v AND e1.v < e3.v"
    );
    let four_cliques = format!(
        "WITH {UE} SELECT COUNT(*) FROM ue e1
         JOIN ue e2 ON e2.a = e1.a
         JOIN ue e3 ON e3.a = e1.a
         JOIN ue e4 ON e4.a = e1.b AND e4.b = e2.b
         JOIN ue e5 ON e5.a = e1.b AND e5.b = e3.b
         JOIN ue e6 ON e6.a = e2.b AND e6.b = e3.b
         WHERE e1.b < e2.b AND e2.b < e3.b"
    );
    let mut graphs = standard_graphs();
    graphs.push(gen_rmat(7, 10, 0x5EED_0007)); // 128 vertices, 1,280 edges
    for graph in graphs {
        let (_dir, db) = open_graph_db(&graph, "x7");
        let cycles = oracle_four_cycles(&graph);
        let cliques = oracle_four_cliques(&graph);
        match graph.name.as_str() {
            // K10: choose 4 vertices, 3 distinct 4-cycles each; C(10, 4) 4-cliques.
            "complete_K10" => assert_eq!((cycles, cliques), (630, 210)),
            "path_16" | "star_15" => assert_eq!((cycles, cliques), (0, 0)),
            "grid_4x5" => assert_eq!((cycles, cliques), (12, 0)),
            _ => {}
        }
        let edges = undirected_edge_count(&graph);
        for (name, sql, expected, input_rows) in [
            ("four_cycles", &four_cycles, cycles, 4 * 2 * edges),
            ("four_cliques", &four_cliques, cliques, 6 * edges),
        ] {
            for workers in [1, 4] {
                let label = format!("{} {name} workers={workers}", graph.name);
                run_wcoj_count(
                    &db,
                    &label,
                    &[
                        "SET multiway_join = on",
                        &format!("SET worker_threads = {workers}"),
                    ],
                    sql,
                    expected,
                    input_rows,
                );
                let stats = run_wcoj_count(
                    &db,
                    &format!("{label} spill"),
                    &[
                        "SET multiway_join = on",
                        &format!("SET worker_threads = {workers}"),
                        "SET statement_memory_limit_bytes = 65536",
                    ],
                    sql,
                    expected,
                    input_rows,
                );
                if graph.edges.len() > 1000 {
                    assert!(stats.multiway_partitions > 1, "[{label}] {stats:?}");
                }
            }
        }
    }
}

/// X6: multi-source BFS with `UINT64` bitsets: source `i` owns bit `1 << i`; walks propagate
/// bitsets, `BIT_OR` merges them per vertex, and `&`, `|`, `~` and `bit_count` read them.
#[test]
fn x6_multi_source_bfs_with_uint64_bitsets() {
    const MAX_HOPS: i64 = 6;
    for graph in standard_graphs() {
        let (_dir, db) = open_recursive_graph_db(&graph, "x6");
        let k = graph.nodes.len().min(64);
        let sources: Vec<i64> = (0..k)
            .map(|i| graph.nodes[i * graph.nodes.len() / k])
            .collect();
        let values: Vec<String> = sources
            .iter()
            .enumerate()
            .map(|(i, s)| format!("({i}, {s})"))
            .collect();
        let sql = format!(
            "WITH RECURSIVE f(v, lvl, bits) AS (
                 SELECT s, 0, CAST(1 AS UINT64) << i FROM (VALUES {}) AS src(i, s)
                 UNION
                 SELECT e.dst, f.lvl + 1, f.bits FROM f JOIN edges e ON e.src = f.v
                 WHERE f.lvl < {MAX_HOPS}
             ),
             m AS (
                 SELECT v, BIT_OR(bits) AS reach,
                        COALESCE(BIT_OR(bits) FILTER (WHERE lvl <= 2), CAST(0 AS UINT64)) AS near
                 FROM f GROUP BY v
             )
             SELECT v, reach, bit_count(reach), near, bit_count(reach & ~near),
                    (reach & CAST(3 AS UINT64)) = CAST(3 AS UINT64),
                    reach | near = reach
             FROM m",
            values.join(", ")
        );

        // Oracle: source `i` reaches `v` within `h` hops iff its BFS distance is at most `h`.
        let mut reach: BTreeMap<i64, (u64, u64)> = BTreeMap::new();
        for (i, &s) in sources.iter().enumerate() {
            for (v, d) in distances(&graph, s) {
                let slot = reach.entry(v).or_default();
                if d <= MAX_HOPS {
                    slot.0 |= 1u64 << i;
                }
                if d <= 2 {
                    slot.1 |= 1u64 << i;
                }
            }
        }
        let expected: Vec<Vec<Value>> = reach
            .into_iter()
            .filter(|(_, (r, _))| *r != 0)
            .map(|(v, (r, n))| {
                vec![
                    Value::Int64(v),
                    Value::UInt64(r),
                    Value::Int64(i64::from(r.count_ones())),
                    Value::UInt64(n),
                    Value::Int64(i64::from((r & !n).count_ones())),
                    Value::Bool(r & 3 == 3),
                    Value::Bool(true),
                ]
            })
            .collect();
        run_query_matrix(&db, &graph.name, "x6_ms_bfs_bitsets", &sql, &expected);
    }
}

/// The smallest vertex of the strongly connected component of every vertex.
fn oracle_scc(g: &Graph) -> BTreeMap<i64, i64> {
    let reach = oracle_transitive_closure(g);
    g.nodes
        .iter()
        .map(|&v| {
            let mutual = |&&u: &&i64| u == v || reach.contains(&(u, v)) && reach.contains(&(v, u));
            (v, *g.nodes.iter().filter(mutual).min().unwrap())
        })
        .collect()
}

const X4_PAIRS: &str = "WITH RECURSIVE tc(a, b) AS (
    SELECT id, id FROM nodes
    UNION SELECT src, dst FROM edges
    UNION SELECT x.a, y.b FROM tc x JOIN tc y ON x.b = y.a
) SELECT f.a, MIN(f.b) FROM tc f JOIN tc b ON b.a = f.b AND b.b = f.a GROUP BY f.a";

/// Each round gives every open vertex the largest open vertex that reaches it as its color.
/// The vertices that reach a color's root within the color are one component.
const X4_COLORING: &str = "WITH RECURSIVE scc(v, comp) USING KEY (v) AS (
    SELECT id, CAST(NULL AS BIGINT) FROM nodes
    UNION ALL
    (WITH RECURSIVE
        live(v) AS (SELECT s.v FROM recurring.scc s WHERE s.comp IS NULL),
        sub(a, b) AS (
            SELECT DISTINCT e.src, e.dst FROM edges e
            JOIN live x ON x.v = e.src JOIN live y ON y.v = e.dst
        ),
        color(v, c) USING KEY (v) AS (
            SELECT v, v FROM live
            UNION ALL
            SELECT n.v, n.c FROM (
                SELECT s.b AS v, MAX(k.c) AS c FROM color k JOIN sub s ON s.a = k.v GROUP BY s.b
            ) n JOIN recurring.color o ON o.v = n.v WHERE n.c > o.c
        ),
        back(v, c) AS (
            SELECT v, c FROM color WHERE v = c
            UNION
            SELECT s.a, b.c FROM back b JOIN sub s ON s.b = b.v
            JOIN color k ON k.v = s.a AND k.c = b.c
        )
    SELECT v, c FROM back)
) SELECT v, MIN(v) OVER (PARTITION BY comp) FROM scc";

#[test]
fn x4_strongly_connected_components_by_pairs_and_coloring() {
    let mut spilled = false;
    for graph in standard_graphs() {
        let (_dir, db) = open_recursive_graph_db(&graph, "x4");
        let expected: Vec<Vec<Value>> = oracle_scc(&graph)
            .into_iter()
            .map(|(v, c)| ints(&[v, c]))
            .collect();
        for (name, sql) in [("X4 pairs", X4_PAIRS), ("X4 coloring", X4_COLORING)] {
            spilled |= run_query_matrix_params(&db, &graph.name, name, sql, &[], &expected);
        }
    }
    assert!(spilled);
}

/// Undirected simple edges `(id, a, b, w)` with `a < b`. The few distinct weights force ties,
/// which `id` breaks, so that the forest is unique.
fn weighted_edges(g: &Graph) -> Vec<(i64, i64, i64, i64)> {
    let adj = adjacency(g);
    adj.iter()
        .flat_map(|(&a, ns)| ns.iter().filter(move |&&b| a < b).map(move |&b| (a, b)))
        .map(|(a, b)| (a * 1000 + b, a, b, (a * 31 + b * 17) % 7))
        .collect()
}

/// Kruskal's algorithm in `(w, id)` order.
fn oracle_x5_forest(g: &Graph) -> Vec<Vec<Value>> {
    let mut comp: BTreeMap<i64, i64> = g.nodes.iter().map(|&v| (v, v)).collect();
    let mut edges = weighted_edges(g);
    edges.sort_by_key(|&(id, _, _, w)| (w, id));
    let mut out = Vec::new();
    for (id, a, b, _) in edges {
        let (ca, cb) = (comp[&a], comp[&b]);
        if ca != cb {
            comp.values_mut()
                .filter(|c| **c == cb)
                .for_each(|c| *c = ca);
            out.push(ints(&[id]));
        }
    }
    out
}

/// State rows are `(0, vertex, label)` and `(1, edge, 0)` for the edges of the forest. Every
/// round picks the lightest edge that leaves each component. The nested recursion then
/// merges the components that those edges connect.
const X5_BORUVKA: &str = "WITH RECURSIVE msf(kind, x, y) USING KEY (kind, x) AS (
    SELECT 0, id, id FROM nodes
    UNION ALL
    (WITH RECURSIVE
        crossing(id, w, la, lb) AS (
            SELECT e.id, e.w, p.y, q.y FROM wedges e
            JOIN recurring.msf p ON p.kind = 0 AND p.x = e.a
            JOIN recurring.msf q ON q.kind = 0 AND q.x = e.b
            WHERE p.y <> q.y
        ),
        sides(id, w, l, m) AS (
            SELECT id, w, la, lb FROM crossing UNION ALL SELECT id, w, lb, la FROM crossing
        ),
        picked(l, m, id) AS (
            SELECT l, ARG_MIN(m, ROW(w, id)), ARG_MIN(id, ROW(w, id)) FROM sides GROUP BY l
        ),
        link(l, m) AS (SELECT l, m FROM picked UNION SELECT m, l FROM picked),
        merged(l, m) USING KEY (l) AS (
            SELECT l, l FROM picked
            UNION ALL
            SELECT n.l, n.m FROM (
                SELECT k.m AS l, MIN(r.m) AS m FROM merged r JOIN link k ON k.l = r.l GROUP BY k.m
            ) n JOIN recurring.merged o ON o.l = n.l WHERE n.m < o.m
        )
    SELECT 0, s.x, g.m FROM recurring.msf s JOIN merged g ON g.l = s.y WHERE s.kind = 0
    UNION ALL
    SELECT DISTINCT 1, id, CAST(0 AS BIGINT) FROM picked)
) SELECT x FROM msf WHERE kind = 1";

#[test]
fn x5_boruvka_minimum_spanning_forest() {
    let mut spilled = false;
    for graph in standard_graphs() {
        let (_dir, db) = open_recursive_graph_db(&graph, "x5");
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute("CREATE TABLE wedges (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT, w BIGINT)")
            .unwrap();
        let tid = db.table_id("wedges").unwrap();
        let mut tx = db.begin_txn();
        for (id, a, b, w) in weighted_edges(&graph) {
            tx.insert(tid, ints(&[id, a, b, w])).unwrap();
        }
        tx.commit().unwrap();
        let expected = oracle_x5_forest(&graph);
        spilled |= run_query_matrix_params(&db, &graph.name, "X5", X5_BORUVKA, &[], &expected);
    }
    assert!(spilled);
}

const X8_KEYED: &str = "SELECT n.id, r.v, r.d FROM nodes n, LATERAL (
    WITH RECURSIVE bfs(v, d) USING KEY (v) AS (
        SELECT n.id, 0
        UNION ALL
        SELECT DISTINCT e.dst, f.d + 1 FROM bfs f JOIN edges e ON e.src = f.v
        LEFT JOIN recurring.bfs s ON s.v = e.dst WHERE s.v IS NULL
    ) SELECT v, d FROM bfs
) r";

#[test]
fn x8_per_source_bfs_through_a_lateral_recursive_cte() {
    let mut spilled = false;
    for graph in standard_graphs() {
        let (_dir, db) = open_recursive_graph_db(&graph, "x8");
        let dist: Vec<(i64, i64, i64)> = graph
            .nodes
            .iter()
            .flat_map(|&s| {
                distances(&graph, s)
                    .into_iter()
                    .map(move |(v, d)| (s, v, d))
            })
            .collect();
        let all: Vec<_> = dist.iter().map(|&(s, v, d)| ints(&[s, v, d])).collect();
        spilled |= run_query_matrix_params(&db, &graph.name, "X8", X8_KEYED, &[], &all);

        // The outer row also sets the bound of the recursion.
        let near = "SELECT n.id, r.v FROM nodes n, LATERAL (
            WITH RECURSIVE walk(v, d) AS (
                SELECT n.id, 0
                UNION
                SELECT e.dst, w.d + 1 FROM walk w JOIN edges e ON e.src = w.v WHERE w.d < n.id % 3
            ) SELECT DISTINCT v FROM walk
        ) r";
        let expected: Vec<_> = dist
            .iter()
            .filter(|(s, _, d)| *d <= s % 3)
            .map(|&(s, v, _)| ints(&[s, v]))
            .collect();
        run_query_matrix_params(&db, &graph.name, "X8 bounded", near, &[], &expected);

        // As a scalar subquery, and with no row for some of the outer rows.
        let count = "SELECT n.id, (
            WITH RECURSIVE r(v) AS (
                SELECT e.dst FROM edges e WHERE e.src = n.id
                UNION SELECT e.dst FROM r JOIN edges e ON e.src = r.v
            ) SELECT COUNT(*) FROM r
        ) FROM nodes n";
        let reach = oracle_transitive_closure(&graph);
        let expected: Vec<_> = graph
            .nodes
            .iter()
            .map(|&s| ints(&[s, reach.iter().filter(|p| p.0 == s).count() as i64]))
            .collect();
        run_query_matrix_params(&db, &graph.name, "X8 count", count, &[], &expected);
    }
    assert!(spilled);
}

#[test]
fn x9_incremental_reachability_and_degree_views() {
    let views = [
        (
            "reach",
            "WITH RECURSIVE r(v) AS (SELECT CAST(0 AS BIGINT)
            UNION SELECT e.dst FROM r JOIN edges e ON e.src = r.v) SELECT v FROM r",
        ),
        ("closure", X1_TC),
        (
            "per_source",
            "SELECT n.id, r.v FROM nodes n, LATERAL (WITH RECURSIVE r(v) AS (SELECT n.id
            UNION SELECT e.dst FROM r JOIN edges e ON e.src = r.v) SELECT v FROM r) r",
        ),
        (
            "degree",
            "SELECT n.id, COUNT(*) FILTER (WHERE x.out) AS o, COUNT(*) FILTER (WHERE NOT x.out) AS i
            FROM nodes n LEFT JOIN (SELECT src AS v, true AS out FROM edges
            UNION ALL SELECT dst, false FROM edges) x ON x.v = n.id GROUP BY n.id",
        ),
    ];
    fn check(s: &mut SqlSession, g: &Graph, views: &[(&str, &str)], when: &str) {
        let mut rows = |sql: &str| canonicalize_multiset(&query_rows(s.execute(sql).unwrap()));
        for (name, sql) in views {
            let got = rows(&format!("SELECT * FROM {name}"));
            assert_eq!(got, rows(sql), "{} {name} {when}", g.name);
        }
        let closure = oracle_transitive_closure(g);
        let expected: Vec<_> = closure.iter().map(|&(a, b)| ints(&[a, b])).collect();
        let got = rows("SELECT a, b FROM closure");
        assert_eq!(got, canonicalize_multiset(&expected), "{} {when}", g.name);
        let expected: Vec<_> = distances(g, 0).keys().map(|&v| ints(&[v])).collect();
        let got = rows("SELECT v FROM reach");
        assert_eq!(got, canonicalize_multiset(&expected), "{} {when}", g.name);
        let degree = |v: i64| {
            let o = g.edges.iter().filter(|e| e.0 == v).count() as i64;
            let i = g.edges.iter().filter(|e| e.1 == v).count() as i64;
            // `COUNT(*) FILTER` skips the padded row of an isolated vertex.
            ints(&[v, o, i])
        };
        let expected: Vec<_> = g.nodes.iter().map(|&v| degree(v)).collect();
        let got = rows("SELECT * FROM degree");
        assert_eq!(got, canonicalize_multiset(&expected), "{} {when}", g.name);
    }
    for mut graph in [
        gen_path(12),
        gen_cycle(9),
        gen_disconnected_union(),
        gen_erdos_renyi(14, 0.12, 0x5EED_0009),
        gen_rmat(4, 2, 0x5EED_0090),
    ] {
        let (dir, db) = open_graph_db(&graph, "x9");
        let mut s = SqlSession::new(db);
        for (name, sql) in &views {
            s.execute(&format!("CREATE MATERIALIZED VIEW {name} AS {sql}"))
                .unwrap_or_else(|e| panic!("{name}: {e}"));
        }
        check(&mut s, &graph, &views, "bootstrap");
        let mut rng = SplitMix64::new(0x9E9);
        for step in 0..18 {
            let mut pick = |n: usize| (rng.next_u64() % n as u64) as usize;
            let n = graph.nodes.len();
            let (a, b, c) = (pick(n), pick(n), pick(n));
            let (a, b, c) = (graph.nodes[a], graph.nodes[b], graph.nodes[c]);
            let change = match pick(3) {
                0 => {
                    graph.edges.extend([(a, b, 1.0), (b, c, 1.0)]);
                    format!("INSERT INTO edges VALUES ({a}, {b}, 1.0), ({b}, {c}, 1.0)")
                }
                1 if !graph.edges.is_empty() => {
                    let (x, y, _) = graph.edges[pick(graph.edges.len())];
                    graph.edges.retain(|e| (e.0, e.1) != (x, y));
                    format!("DELETE FROM edges WHERE src = {x} AND dst = {y}")
                }
                _ => {
                    graph
                        .edges
                        .iter_mut()
                        .filter(|e| e.0 == a)
                        .for_each(|e| e.1 = c);
                    format!("UPDATE edges SET dst = {c} WHERE src = {a}")
                }
            };
            s.execute(&change)
                .unwrap_or_else(|e| panic!("{change}: {e}"));
            check(&mut s, &graph, &views, &format!("{step}: {change}"));
            if step == 6 {
                for (name, _) in &views {
                    s.db().checkpoint_view(name).unwrap();
                }
            }
            if step == 11 {
                // Changes since the checkpoint are replayed.
                drop(s);
                let config = DbConfig {
                    sync_on_commit: false,
                    ..DbConfig::default()
                };
                s = SqlSession::new(Arc::new(Database::open(&dir.0, config).unwrap()));
                let stats = s.db().stats().view_recovery;
                assert_eq!((stats.restored, stats.base_scans), (views.len() as u64, 0));
                check(&mut s, &graph, &views, "reopen");
            }
        }
    }
}

fn open_union_db(graph: &Graph, tag: &str) -> (TestDir, Arc<Database>) {
    open_graph_with(
        graph,
        tag,
        ExecutionConfig::default().spill_trigger_ratio,
        7,
    )
}

/// The sorted rows of a recursion, which must be the same with one worker and with many.
/// Also returns how often the set of known numbers was given up, with each number of workers.
fn union_rows(
    db: &Arc<Database>,
    settings: &[&str],
    sql: &str,
) -> (Vec<Vec<OrdValue>>, [usize; 2]) {
    let mut results = [1, 7].map(|workers| {
        let mut s = SqlSession::new(Arc::clone(db));
        s.execute(&format!("SET worker_threads = {workers}"))
            .unwrap();
        for setting in settings {
            s.execute(setting).unwrap();
        }
        let (result, profile) = fdb::exec::profile::measure(false, || s.execute(sql).unwrap());
        assert_eq!(db.memory_manager().used_bytes(), 0, "{sql}");
        assert_eq!(db.spill_manager().active_file_count(), 0, "{sql}");
        let given_up = profile.calls.get("recursive_sets_given_up").copied();
        (
            canonicalize_multiset(&query_rows(result)),
            given_up.unwrap_or(0),
        )
    });
    let rows = std::mem::take(&mut results[1].0);
    assert!(results[0].0 == rows, "{sql}");
    (rows, [results[0].1, results[1].1])
}

#[test]
fn a_union_of_numbers_returns_each_row_once() {
    // Every node has many paths from every other one.
    let graph = gen_rmat(7, 8, 21);
    let (_dir, db) = open_union_db(&graph, "union_numbers");
    let reachable = oracle_transitive_closure(&graph);
    let sources: Vec<i64> = (0..16).collect();
    // Each node as a value of each type.
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute("CREATE TABLE m (id BIGINT PRIMARY KEY, a INT, b BIGINT, c UINT64, d TIMESTAMP)")
        .unwrap();
    type Convert = fn(i64) -> Value;
    let types: [(&str, Convert); 4] = [
        ("a", |v| Value::Int32(v as i32 - 9)),
        ("b", |v| Value::Int64(i64::MAX - v)),
        ("c", |v| Value::UInt64(u64::MAX - v as u64)),
        ("d", |v| Value::Timestamp(9 - v)),
    ];
    let m = db.table_id("m").unwrap();
    let mut tx = db.begin_txn();
    for &id in &graph.nodes {
        let values = types.iter().map(|(_, value)| value(id));
        tx.insert(m, std::iter::once(Value::Int64(id)).chain(values).collect())
            .unwrap();
    }
    tx.commit().unwrap();
    for (i, &(ty, value)) in types.iter().enumerate() {
        let (other, other_value) = types[(i + 1) % types.len()];
        let sql = format!(
            "WITH RECURSIVE r(s, v) AS (
                SELECT {other}, {ty} FROM m WHERE id < 16 UNION
                SELECT r.s, y.{ty} FROM r JOIN m x ON x.{ty} = r.v
                JOIN edges e ON e.src = x.id JOIN m y ON y.id = e.dst
             ) SELECT s, v FROM r"
        );
        let expected: BTreeSet<(i64, i64)> = (sources.iter().map(|&s| (s, s)))
            .chain(reachable.iter().copied().filter(|&(s, _)| s < 16))
            .collect();
        let expected: Vec<_> = (expected.iter())
            .map(|&(s, v)| vec![other_value(s), value(v)])
            .collect();
        let (rows, given_up) = union_rows(&db, &[], &sql);
        assert!(rows == canonicalize_multiset(&expected), "{sql}");
        assert_eq!(given_up, [0, 0]);

        let sql = format!(
            "WITH RECURSIVE r(v) AS (
                SELECT {ty} FROM m WHERE id < 16 UNION
                SELECT y.{ty} FROM r JOIN m x ON x.{ty} = r.v
                JOIN edges e ON e.src = x.id JOIN m y ON y.id = e.dst
             ) SELECT v FROM r"
        );
        let expected: BTreeSet<i64> = (sources.iter().copied())
            .chain(reachable.iter().filter(|(s, _)| *s < 16).map(|&(_, v)| v))
            .collect();
        let expected: Vec<_> = expected.iter().map(|&v| vec![value(v)]).collect();
        let (rows, _) = union_rows(&db, &[], &sql);
        assert!(rows == canonicalize_multiset(&expected), "{sql}");
    }
}

#[test]
fn a_union_keeps_rows_with_null_apart() {
    let (_dir, db) = open_union_db(&gen_path(200), "union_null");
    // Every round returns all kinds of rows again, mixed in one batch. A row without NULL that
    // arrives next to one with NULL must still be recognised.
    let sql = "WITH RECURSIVE x(a, b) AS (
            SELECT NULLIF(id % 3, 0), NULLIF(id % 2, 0) FROM nodes UNION
            SELECT NULLIF((n.id + COALESCE(x.a, 0)) % 5, 0), NULLIF((n.id + COALESCE(x.b, 0)) % 7, 0)
            FROM x JOIN nodes n ON n.id < 100
        ) SELECT a, b FROM x";
    let number = |v: i64| if v == 0 { Value::Null } else { Value::Int64(v) };
    let mut expected = BTreeSet::new();
    let mut frontier: BTreeSet<(i64, i64)> = (0..200).map(|id| (id % 3, id % 2)).collect();
    while !frontier.is_empty() {
        expected.extend(frontier.iter().copied());
        frontier = (frontier.iter())
            .flat_map(|&(a, b)| (0..100).map(move |id| ((id + a) % 5, (id + b) % 7)))
            .filter(|row| !expected.contains(row))
            .collect();
    }
    assert!(
        [(0, 0), (0, 1), (1, 0), (1, 1)]
            .iter()
            .all(|r| expected.contains(r))
    );
    let expected: Vec<_> = (expected.iter())
        .map(|&(a, b)| vec![number(a), number(b)])
        .collect();
    let (rows, _) = union_rows(&db, &[], sql);
    assert_eq!(rows, canonicalize_multiset(&expected));
}

#[test]
fn a_union_changes_to_the_spilling_store_with_little_memory() {
    let graph = gen_rmat(8, 8, 5);
    let (_dir, db) = open_union_db(&graph, "union_memory");
    let sql = "WITH RECURSIVE r(s, v) AS (
            SELECT id, id FROM nodes UNION
            SELECT r.s, NULLIF(e.dst, 7) FROM r JOIN edges e ON e.src = r.v
        ) SELECT s, v FROM r";
    let mut expected = BTreeSet::new();
    let mut next: BTreeMap<i64, BTreeSet<i64>> = BTreeMap::new();
    for &(src, dst, _) in &graph.edges {
        next.entry(src).or_default().insert(dst);
    }
    for &source in &graph.nodes {
        let mut todo = vec![Some(source)];
        while let Some(node) = todo.pop() {
            if !expected.insert((source, node)) {
                continue;
            }
            if let Some(next) = node.and_then(|node| next.get(&node)) {
                todo.extend(next.iter().map(|&v| (v != 7).then_some(v)));
            }
        }
    }
    let expected: Vec<_> = (expected.iter())
        .map(|&(s, v)| vec![Value::Int64(s), v.map_or(Value::Null, Value::Int64)])
        .collect();
    let expected = canonicalize_multiset(&expected);
    assert!(expected.len() > 20_000, "{}", expected.len());
    let before = db.spill_manager().total_bytes_spilled();
    let (rows, given_up) = union_rows(&db, &[], sql);
    assert!(rows == expected, "{} rows", rows.len());
    assert_eq!(given_up, [0, 0]);
    assert_eq!(db.spill_manager().total_bytes_spilled(), before);
    // The first rounds fit. Then the set is given up, by one worker only.
    let little = "SET statement_memory_limit_bytes = 1048576";
    let (rows, given_up) = union_rows(&db, &[little], sql);
    assert!(rows == expected, "{} rows", rows.len());
    assert_eq!(given_up, [1, 1]);
    assert!(db.spill_manager().total_bytes_spilled() > before);

    // A cancelled recursion releases the set.
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute("SET worker_threads = 7").unwrap();
    let token = fdb::CancelToken::new();
    let other = token.clone();
    let monitor = Arc::clone(&db);
    let cancel = std::thread::spawn(move || {
        let start = std::time::Instant::now();
        while monitor.memory_manager().used_bytes() < 1 << 20 && start.elapsed().as_secs() < 10 {
            std::thread::yield_now();
        }
        other.cancel();
    });
    let endless = "WITH RECURSIVE r(s, v) AS (
            SELECT id, id FROM nodes UNION
            SELECT r.s + 1, n.id FROM r JOIN nodes n ON n.id % 16 = r.v % 16
        ) SELECT s, v FROM r";
    let result = s.execute_stream_params_with_token(endless, &[], token);
    cancel.join().unwrap();
    assert!(matches!(result, Err(fdb::Error::Cancelled)));
    drop(result);
    assert_eq!(db.memory_manager().used_bytes(), 0);
    assert_eq!(db.spill_manager().active_file_count(), 0);
}

#[test]
fn the_row_limit_counts_rows_of_all_workers() {
    let graph = gen_complete(40);
    let (_dir, db) = open_union_db(&graph, "union_limit");
    let sql = "WITH RECURSIVE r(s, v) AS (
            SELECT id, id FROM nodes UNION SELECT r.s, e.dst FROM r JOIN edges e ON e.src = r.v
        ) SELECT s, v FROM r";
    // Edges only lead to larger nodes, so `v` is reached from `v + 1` nodes. It has `39 - v` edges.
    let steps: usize = (0..40).map(|v| (v + 1) * (39 - v)).sum();
    for workers in [1, 7] {
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute(&format!("SET worker_threads = {workers}"))
            .unwrap();
        s.execute(&format!("SET max_recursion_rows = {steps}"))
            .unwrap();
        assert_eq!(query_rows(s.execute(sql).unwrap()).len(), 820);
        s.execute(&format!("SET max_recursion_rows = {}", steps - 1))
            .unwrap();
        match s.execute(sql) {
            Err(fdb::Error::RecursionLimitExceeded {
                kind: fdb::RecursionLimitKind::Rows,
                count,
                limit,
                ..
            }) => {
                assert_eq!((limit, count), (steps as u64 - 1, steps as u64));
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(db.memory_manager().used_bytes(), 0);
        assert_eq!(db.spill_manager().active_file_count(), 0);
    }
}
