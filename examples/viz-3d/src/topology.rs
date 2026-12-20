//! Topology builders for the viz-3d demo.
//!
//! Select a topology via the `TOPOLOGY` environment variable:
//!
//! | Value                | Description                                        |
//! |----------------------|----------------------------------------------------|
//! | `grid` (default)     | 5×5 row-major DAG; alternating types               |
//! | `grid:RxC`           | R×C grid, e.g. `grid:3x4`                         |
//! | `ring:N`             | N nodes alternating two types                      |
//! | `star:N`             | Gateway hub + N Worker spokes                      |
//! | `chain:N`            | N nodes; first is Gateway, rest Worker             |
//! | `pipeline[:N]`       | Sensor → Worker(s) → Actuator linear chain         |
//! | `watchdog[:N]`       | 1 supervisor + N workers (default 3)               |
//! | `assembly-line[:N]`  | sensor + N worker stages + actuator + supervisor   |
//!
//! Multiple cell types are supported via [`CellType`]. Each topology assigns
//! types by structural position (hub vs. spoke, even vs. odd index, etc.).
//! If only one type is provided all nodes use it.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::State;
use axum::response::IntoResponse as _;
use axum::Json;

// ── Public API ────────────────────────────────────────────────────────────────

/// Describes one flavour of cell module.
#[derive(Clone)]
pub struct CellType {
    /// Human-readable name shown in startup banner.
    pub name: &'static str,
    /// Compiled WASM bytes.
    pub wasm: Vec<u8>,
    /// Node role assigned to cells of this type.
    pub role: azulejos_core::graph::NodeRole,
}

/// Parse `TOPOLOGY` env var and build the selected topology.
pub async fn build_from_env(
    app: Arc<control_plane::state::AppState>,
    types: Vec<CellType>,
) -> anyhow::Result<TopologyInfo> {
    let spec = std::env::var("TOPOLOGY").unwrap_or_else(|_| "grid".to_string());
    build(&spec, app, types).await
}

pub struct TopologyInfo {
    pub description: String,
    pub node_count: usize,
    pub edge_count: usize,
}

// ── Builder dispatch ──────────────────────────────────────────────────────────

async fn build(
    spec: &str,
    app: Arc<control_plane::state::AppState>,
    types: Vec<CellType>,
) -> anyhow::Result<TopologyInfo> {
    anyhow::ensure!(!types.is_empty(), "at least one CellType is required");
    let (kind, args) = spec.split_once(':').unwrap_or((spec, ""));

    match kind.to_ascii_lowercase().as_str() {
        "grid" | "" => {
            let (rows, cols) = parse_pair(args, 5, 5)?;
            build_grid(app, types, rows, cols).await
        }
        "ring" => {
            let n = parse_single(args, 8)?;
            build_ring(app, types, n).await
        }
        "star" => {
            let n = parse_single(args, 6)?;
            build_star(app, types, n).await
        }
        "chain" => {
            let n = parse_single(args, 6)?;
            build_chain(app, types, n).await
        }
        "pipeline" => {
            let n = parse_single(args, 5)?;
            build_pipeline(app, types, n).await
        }
        "watchdog" => {
            let n = parse_single(args, 3)?;
            build_watchdog(app, types, n).await
        }
        "assembly-line" | "assembly_line" => {
            let n = parse_single(args, 3)?;
            build_assembly_line(app, types, n).await
        }
        other => anyhow::bail!(
            "unknown topology '{other}'. Valid: grid[:RxC], ring[:N], star[:N], chain[:N], pipeline[:N], watchdog[:N], assembly-line[:N]"
        ),
    }
}

// ── Arg parsing helpers ───────────────────────────────────────────────────────

fn parse_single(s: &str, default: usize) -> anyhow::Result<usize> {
    if s.is_empty() {
        return Ok(default);
    }
    s.parse::<usize>()
        .map_err(|_| anyhow::anyhow!("expected integer, got '{s}'"))
}

fn parse_pair(s: &str, dr: usize, dc: usize) -> anyhow::Result<(usize, usize)> {
    if s.is_empty() {
        return Ok((dr, dc));
    }
    let (a, b) = s
        .split_once('x')
        .ok_or_else(|| anyhow::anyhow!("expected RxC format, got '{s}'"))?;
    Ok((
        a.parse::<usize>()
            .map_err(|_| anyhow::anyhow!("bad row count '{a}'"))?,
        b.parse::<usize>()
            .map_err(|_| anyhow::anyhow!("bad col count '{b}'"))?,
    ))
}

// ── Shared helpers ────────────────────────────────────────────────────────────

/// Upload a WASM module and return its ModuleId, deduplicating by content hash.
async fn upload_module(
    app: &Arc<control_plane::state::AppState>,
    wasm: Vec<u8>,
) -> anyhow::Result<azulejos_core::ids::ModuleId> {
    let (_, Json(j)) =
        control_plane::handlers::modules::upload_module(State(Arc::clone(app)), Bytes::from(wasm))
            .await
            .map_err(|e| anyhow::anyhow!("upload_module: {}", e.into_response().status()))?;
    let id = j["module_id"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("missing module_id"))?
        .to_string();
    Ok(azulejos_core::ids::ModuleId(id))
}

async fn create_cell(
    app: &Arc<control_plane::state::AppState>,
    module_id: &azulejos_core::ids::ModuleId,
    role: azulejos_core::graph::NodeRole,
    name: &str,
) -> anyhow::Result<azulejos_core::ids::CellId> {
    let policy = azulejos_core::Policy::default_for_role(&role)
        .map_err(|e| anyhow::anyhow!("policy for role: {e}"))?;
    let mut initial_state = std::collections::BTreeMap::new();
    initial_state.insert(
        "name".to_string(),
        azulejos_core::state::StateValue::Text(name.to_string()),
    );
    let req = azulejos_core::cell::CreateCellRequest {
        module_id: module_id.clone(),
        policy,
        role,
        initial_state: Some(initial_state),
    };
    let (_, Json(j)) =
        control_plane::handlers::cells::create_cell(State(Arc::clone(app)), axum::Json(req))
            .await
            .map_err(|e| anyhow::anyhow!("create_cell: {}", e.into_response().status()))?;
    let id = j["cell_id"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("missing cell_id"))?
        .to_string();
    let uuid = uuid::Uuid::parse_str(&id).map_err(|e| anyhow::anyhow!("invalid cell uuid: {e}"))?;
    Ok(azulejos_core::ids::CellId(uuid))
}

async fn add_edge(
    app: &Arc<control_plane::state::AppState>,
    from: azulejos_core::ids::CellId,
    to: azulejos_core::ids::CellId,
) -> anyhow::Result<()> {
    let kind = azulejos_core::graph::EdgeKind::MessageChannel {
        channels: vec![azulejos_core::ids::ChannelId("tick".to_string())],
        direction: azulejos_core::graph::EdgeDirection::Unidirectional,
    };
    app.graph
        .add_edge(from, to, kind)
        .await
        .map(|_| ())
        .map_err(|e| anyhow::anyhow!("add_edge: {e}"))
}

/// Alias for `add_edge` — creates a MessageChannel edge.
async fn add_message_edge(
    app: &Arc<control_plane::state::AppState>,
    from: azulejos_core::ids::CellId,
    to: azulejos_core::ids::CellId,
) -> anyhow::Result<()> {
    add_edge(app, from, to).await
}

async fn add_supervisory_edge(
    app: &Arc<control_plane::state::AppState>,
    supervisor: azulejos_core::ids::CellId,
    target: azulejos_core::ids::CellId,
    can_restart: bool,
) -> anyhow::Result<()> {
    let kind = azulejos_core::graph::EdgeKind::Supervisory {
        can_inspect: true,
        can_restart,
        can_terminate: false,
    };
    app.graph
        .add_edge(supervisor, target, kind)
        .await
        .map(|_| ())
        .map_err(|e| anyhow::anyhow!("add_supervisory_edge: {e}"))
}

async fn add_depends_on_edge(
    app: &Arc<control_plane::state::AppState>,
    from: azulejos_core::ids::CellId,
    to: azulejos_core::ids::CellId,
    lifecycle_coupled: bool,
) -> anyhow::Result<()> {
    let kind = azulejos_core::graph::EdgeKind::DependsOn { lifecycle_coupled };
    app.graph
        .add_edge(from, to, kind)
        .await
        .map(|_| ())
        .map_err(|e| anyhow::anyhow!("add_depends_on_edge: {e}"))
}

/// Upload all unique WASM modules.
/// Returns module IDs in the same order as `types`.
async fn prepare_types(
    app: &Arc<control_plane::state::AppState>,
    types: &[CellType],
) -> anyhow::Result<Vec<azulejos_core::ids::ModuleId>> {
    let mut ids = Vec::with_capacity(types.len());
    for t in types {
        ids.push(upload_module(app, t.wasm.clone()).await?);
    }
    Ok(ids)
}

/// Pick a cell type by index, wrapping around if there are fewer types than nodes.
#[inline]
fn pick(
    types: &[CellType],
    ids: &[azulejos_core::ids::ModuleId],
    idx: usize,
) -> (azulejos_core::ids::ModuleId, azulejos_core::graph::NodeRole) {
    let i = idx % types.len();
    (ids[i].clone(), types[i].role.clone())
}

// ── Topology implementations ──────────────────────────────────────────────────

/// Grid (row-major DAG): right-edges and down-edges.
/// Node at (r, c) uses type index (r + c) % num_types — a checker pattern.
async fn build_grid(
    app: Arc<control_plane::state::AppState>,
    types: Vec<CellType>,
    rows: usize,
    cols: usize,
) -> anyhow::Result<TopologyInfo> {
    let ids = prepare_types(&app, &types).await?;
    let mut grid: Vec<Vec<azulejos_core::ids::CellId>> = Vec::new();
    for r in 0..rows {
        let mut row = Vec::new();
        for c in 0..cols {
            let (mid, role) = pick(&types, &ids, r + c);
            let name = format!("{}-{r}-{c}", format!("{:?}", role).to_lowercase());
            row.push(create_cell(&app, &mid, role, &name).await?);
        }
        grid.push(row);
    }
    let mut edge_count = 0usize;
    for r in 0..rows {
        for c in 0..cols {
            for (tr, tc) in [(r, c + 1), (r + 1, c)] {
                if tr < rows && tc < cols {
                    add_edge(&app, grid[r][c].clone(), grid[tr][tc].clone()).await?;
                    edge_count += 1;
                }
            }
        }
    }
    Ok(TopologyInfo {
        description: format!("{rows}×{cols} grid DAG"),
        node_count: rows * cols,
        edge_count,
    })
}

/// Ring: nodes alternate types by index.
async fn build_ring(
    app: Arc<control_plane::state::AppState>,
    types: Vec<CellType>,
    n: usize,
) -> anyhow::Result<TopologyInfo> {
    let ids = prepare_types(&app, &types).await?;
    let mut cells = Vec::new();
    for i in 0..n {
        let (mid, role) = pick(&types, &ids, i);
        let name = format!("{}-{i}", format!("{:?}", role).to_lowercase());
        cells.push(create_cell(&app, &mid, role, &name).await?);
    }
    for i in 0..n {
        add_edge(&app, cells[i].clone(), cells[(i + 1) % n].clone()).await?;
    }
    Ok(TopologyInfo {
        description: format!("ring of {n} nodes"),
        node_count: n,
        edge_count: n,
    })
}

/// Pick a cell type matching `role` if available, falling back to `idx % types.len()`.
#[inline]
fn pick_for_role(
    types: &[CellType],
    ids: &[azulejos_core::ids::ModuleId],
    role: &azulejos_core::graph::NodeRole,
    fallback_idx: usize,
) -> azulejos_core::ids::ModuleId {
    if let Some((i, _)) = types.iter().enumerate().find(|(_, t)| &t.role == role) {
        ids[i].clone()
    } else {
        pick(types, ids, fallback_idx).0
    }
}

/// Star: 1 Gateway hub + N Worker spokes (using logger module for Gateway when available).
async fn build_star(
    app: Arc<control_plane::state::AppState>,
    types: Vec<CellType>,
    spokes: usize,
) -> anyhow::Result<TopologyInfo> {
    let ids = prepare_types(&app, &types).await?;
    let hub_mid = pick_for_role(&types, &ids, &azulejos_core::graph::NodeRole::Gateway, 0);
    let hub = create_cell(
        &app,
        &hub_mid,
        azulejos_core::graph::NodeRole::Gateway,
        "hub",
    )
    .await?;
    let worker_mid = pick_for_role(&types, &ids, &azulejos_core::graph::NodeRole::Worker, 0);
    let mut edge_count = 0;
    for i in 0..spokes {
        let name = format!("spoke-{i}");
        let spoke = create_cell(
            &app,
            &worker_mid,
            azulejos_core::graph::NodeRole::Worker,
            &name,
        )
        .await?;
        add_edge(&app, hub.clone(), spoke).await?;
        edge_count += 1;
    }
    Ok(TopologyInfo {
        description: format!("star: 1 Gateway hub + {spokes} Worker spokes"),
        node_count: spokes + 1,
        edge_count,
    })
}

/// Chain: Gateway head followed by Worker nodes.
async fn build_chain(
    app: Arc<control_plane::state::AppState>,
    types: Vec<CellType>,
    n: usize,
) -> anyhow::Result<TopologyInfo> {
    let ids = prepare_types(&app, &types).await?;
    let gw_mid = pick_for_role(&types, &ids, &azulejos_core::graph::NodeRole::Gateway, 0);
    let worker_mid = pick_for_role(&types, &ids, &azulejos_core::graph::NodeRole::Worker, 0);
    let mut cells = Vec::new();
    for i in 0..n {
        let (mid, role, name) = if i == 0 {
            (
                gw_mid.clone(),
                azulejos_core::graph::NodeRole::Gateway,
                "gateway-0".to_string(),
            )
        } else {
            (
                worker_mid.clone(),
                azulejos_core::graph::NodeRole::Worker,
                format!("worker-{i}"),
            )
        };
        cells.push(create_cell(&app, &mid, role, &name).await?);
    }
    for i in 0..n.saturating_sub(1) {
        add_edge(&app, cells[i].clone(), cells[i + 1].clone()).await?;
    }
    Ok(TopologyInfo {
        description: format!("chain of {n} nodes"),
        node_count: n,
        edge_count: n.saturating_sub(1),
    })
}

/// Pipeline: Sensor → Worker(s) → Actuator linear chain.
/// Each node uses the WASM module matching its role when available.
async fn build_pipeline(
    app: Arc<control_plane::state::AppState>,
    types: Vec<CellType>,
    n: usize,
) -> anyhow::Result<TopologyInfo> {
    anyhow::ensure!(n >= 2, "pipeline requires at least 2 nodes");
    let ids = prepare_types(&app, &types).await?;
    let mut cells = Vec::new();
    for i in 0..n {
        let role = if i == 0 {
            azulejos_core::graph::NodeRole::Sensor
        } else if i == n - 1 {
            azulejos_core::graph::NodeRole::Actuator
        } else {
            azulejos_core::graph::NodeRole::Worker
        };
        let mid = pick_for_role(&types, &ids, &role, i);
        let name = if i == 0 {
            "sensor".to_string()
        } else if i == n - 1 {
            "actuator".to_string()
        } else {
            format!("worker-{i}")
        };
        cells.push(create_cell(&app, &mid, role, &name).await?);
    }
    for i in 0..n.saturating_sub(1) {
        add_edge(&app, cells[i].clone(), cells[i + 1].clone()).await?;
    }
    Ok(TopologyInfo {
        description: format!(
            "pipeline of {n} nodes (Sensor→Worker×{}→Actuator)",
            n.saturating_sub(2)
        ),
        node_count: n,
        edge_count: n.saturating_sub(1),
    })
}

/// Watchdog: 1 Supervisor + N Workers (minimum 2 workers).
/// Supervisor uses the read-only logger module (Gateway type) so it complies with
/// `Policy::default_supervisor()` (`StatePermissions::Read`).
/// Supervisor has Supervisory edges (can_restart) to all workers.
/// Worker-0 has lifecycle-coupled DependsOn edges from Workers 1..N (so if Worker-i fails,
/// Worker-0 is suspended).
async fn build_watchdog(
    app: Arc<control_plane::state::AppState>,
    types: Vec<CellType>,
    n: usize,
) -> anyhow::Result<TopologyInfo> {
    let n = n.max(2);
    let ids = prepare_types(&app, &types).await?;

    let sup_mid = pick_for_role(&types, &ids, &azulejos_core::graph::NodeRole::Gateway, 0);
    let supervisor = create_cell(
        &app,
        &sup_mid,
        azulejos_core::graph::NodeRole::Supervisor,
        "supervisor",
    )
    .await?;

    let worker_mid = pick_for_role(&types, &ids, &azulejos_core::graph::NodeRole::Worker, 0);
    let mut workers = Vec::new();
    for i in 0..n {
        workers.push(
            create_cell(
                &app,
                &worker_mid,
                azulejos_core::graph::NodeRole::Worker,
                &format!("worker-{i}"),
            )
            .await?,
        );
    }

    let mut edge_count = 0;
    for w in &workers {
        add_supervisory_edge(&app, supervisor.clone(), w.clone(), true).await?;
        edge_count += 1;
    }
    for i in 1..n {
        add_depends_on_edge(&app, workers[i].clone(), workers[0].clone(), true).await?;
        edge_count += 1;
    }

    Ok(TopologyInfo {
        description: format!("watchdog: 1 supervisor + {n} workers"),
        node_count: n + 1,
        edge_count,
    })
}

/// Assembly-line: Sensor → Worker stages → Actuator, with a side Supervisor watching the middle stage.
async fn build_assembly_line(
    app: Arc<control_plane::state::AppState>,
    types: Vec<CellType>,
    stages: usize,
) -> anyhow::Result<TopologyInfo> {
    let stages = stages.max(1);
    let ids = prepare_types(&app, &types).await?;

    let sensor_mid = pick_for_role(&types, &ids, &azulejos_core::graph::NodeRole::Sensor, 0);
    let sensor = create_cell(
        &app,
        &sensor_mid,
        azulejos_core::graph::NodeRole::Sensor,
        "sensor",
    )
    .await?;

    let worker_mid = pick_for_role(&types, &ids, &azulejos_core::graph::NodeRole::Worker, 0);
    let mut chain = vec![sensor.clone()];
    for i in 0..stages {
        chain.push(
            create_cell(
                &app,
                &worker_mid,
                azulejos_core::graph::NodeRole::Worker,
                &format!("stage-{i}"),
            )
            .await?,
        );
    }
    let actuator_mid = pick_for_role(&types, &ids, &azulejos_core::graph::NodeRole::Actuator, 0);
    let actuator = create_cell(
        &app,
        &actuator_mid,
        azulejos_core::graph::NodeRole::Actuator,
        "actuator",
    )
    .await?;
    chain.push(actuator);

    // Index of the middle worker in `chain` (chain[0] = Sensor, chain[1..=stages] = Workers)
    let mid_idx = 1 + stages / 2;
    let sup_mid = pick_for_role(&types, &ids, &azulejos_core::graph::NodeRole::Gateway, 0);
    let supervisor = create_cell(
        &app,
        &sup_mid,
        azulejos_core::graph::NodeRole::Supervisor,
        "supervisor",
    )
    .await?;

    let mut edge_count = 0;
    for i in 0..chain.len() - 1 {
        add_message_edge(&app, chain[i].clone(), chain[i + 1].clone()).await?;
        edge_count += 1;
    }
    add_supervisory_edge(&app, supervisor, chain[mid_idx].clone(), true).await?;
    edge_count += 1;

    Ok(TopologyInfo {
        description: format!("assembly-line: sensor + {stages} stages + actuator + supervisor"),
        node_count: chain.len() + 1,
        edge_count,
    })
}
