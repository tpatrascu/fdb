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
    open_graph_with_ratio(graph, tag, ExecutionConfig::default().spill_trigger_ratio)
}

// Make even the small topology fixtures exercise the disk path under
// the tight statement cap. The default-memory runs still fit in RAM.
fn open_recursive_graph_db(graph: &Graph, tag: &str) -> (TestDir, Arc<Database>) {
    open_graph_with_ratio(graph, tag, 0.025)
}

fn open_graph_with_ratio(
    graph: &Graph,
    tag: &str,
    spill_trigger_ratio: f64,
) -> (TestDir, Arc<Database>) {
    let dir = TestDir::new(&format!("{tag}_{}", graph.name));
    let db = Arc::new(
        Database::open(
            &dir.0,
            DbConfig {
                sync_on_commit: false,
                exec: ExecutionConfig {
                    worker_threads: 4,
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
