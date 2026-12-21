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
    let dir = TestDir::new(&format!("{tag}_{}", graph.name));
    let db = Arc::new(
        Database::open(
            &dir.0,
            DbConfig {
                sync_on_commit: false,
                exec: ExecutionConfig {
                    worker_threads: 4,
                    target_batch_size: 32,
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
        let rows = query_rows(session.execute(sql).unwrap_or_else(|e| {
            panic!("[{graph_name} / {query_name} / {}] failed: {e}", mode.label)
        }));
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
