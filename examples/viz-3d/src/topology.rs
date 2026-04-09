//! Topology builders for the viz-3d demo.
//!
//! Select a topology via the `TOPOLOGY` environment variable:
//!
//! | Value           | Description                          |
//! |-----------------|--------------------------------------|
//! | `grid` (default)| 5×5 row-major DAG (right + down)     |
//! | `grid:RxC`      | R×C grid, e.g. `grid:3x4`            |
//! | `ring:N`        | N nodes in a directed ring            |
//! | `star:N`        | Hub + N spoke nodes (hub → spokes)   |
//! | `chain:N`       | N nodes in a linear chain            |

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::State;
use axum::Json;
use axum::response::IntoResponse as _;

// ── Public API ────────────────────────────────────────────────────────────────

/// Parse `TOPOLOGY` env var and build the selected topology.
pub async fn build_from_env(
    app: Arc<control_plane::state::AppState>,
    wasm: Vec<u8>,
) -> anyhow::Result<TopologyInfo> {
    let spec = std::env::var("TOPOLOGY").unwrap_or_else(|_| "grid".to_string());
    build(&spec, app, wasm).await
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
    wasm: Vec<u8>,
) -> anyhow::Result<TopologyInfo> {
    let (kind, args) = spec.split_once(':').unwrap_or((spec, ""));

    match kind.to_ascii_lowercase().as_str() {
        "grid" | "" => {
            let (rows, cols) = parse_pair(args, 5, 5)?;
            build_grid(app, wasm, rows, cols).await
        }
        "ring" => {
            let n = parse_single(args, 8)?;
            build_ring(app, wasm, n).await
        }
        "star" => {
            let n = parse_single(args, 6)?;
            build_star(app, wasm, n).await
        }
        "chain" => {
            let n = parse_single(args, 6)?;
            build_chain(app, wasm, n).await
        }
        other => anyhow::bail!(
            "unknown topology '{other}'. Valid: grid[:RxC], ring[:N], star[:N], chain[:N]"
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

async fn upload_module(
    app: &Arc<control_plane::state::AppState>,
    wasm: Vec<u8>,
) -> anyhow::Result<azulejos_core::ids::ModuleId> {
    let (_, Json(j)) = control_plane::handlers::modules::upload_module(
        State(Arc::clone(app)),
        Bytes::from(wasm),
    )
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
    policy: &azulejos_core::Policy,
) -> anyhow::Result<azulejos_core::ids::CellId> {
    let req = azulejos_core::cell::CreateCellRequest {
        module_id: module_id.clone(),
        policy: policy.clone(),
        role: azulejos_core::graph::NodeRole::Worker,
        initial_state: None,
    };
    let (_, Json(j)) = control_plane::handlers::cells::create_cell(
        State(Arc::clone(app)),
        axum::Json(req),
    )
    .await
    .map_err(|e| anyhow::anyhow!("create_cell: {}", e.into_response().status()))?;
    let id = j["cell_id"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("missing cell_id"))?
        .to_string();
    let uuid = uuid::Uuid::parse_str(&id)
        .map_err(|e| anyhow::anyhow!("invalid cell uuid: {e}"))?;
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

async fn prepare(
    app: &Arc<control_plane::state::AppState>,
    wasm: Vec<u8>,
) -> anyhow::Result<(azulejos_core::ids::ModuleId, azulejos_core::Policy)> {
    let module_id = upload_module(app, wasm).await?;
    let policy = azulejos_core::Policy::default_worker()
        .map_err(|e| anyhow::anyhow!("default_worker policy: {e}"))?;
    Ok((module_id, policy))
}

// ── Topology implementations ──────────────────────────────────────────────────

async fn build_grid(
    app: Arc<control_plane::state::AppState>,
    wasm: Vec<u8>,
    rows: usize,
    cols: usize,
) -> anyhow::Result<TopologyInfo> {
    let (module_id, policy) = prepare(&app, wasm).await?;
    let mut grid: Vec<Vec<azulejos_core::ids::CellId>> = Vec::new();
    for _ in 0..rows {
        let mut row = Vec::new();
        for _ in 0..cols {
            row.push(create_cell(&app, &module_id, &policy).await?);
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

async fn build_ring(
    app: Arc<control_plane::state::AppState>,
    wasm: Vec<u8>,
    n: usize,
) -> anyhow::Result<TopologyInfo> {
    let (module_id, policy) = prepare(&app, wasm).await?;
    let mut cells = Vec::new();
    for _ in 0..n {
        cells.push(create_cell(&app, &module_id, &policy).await?);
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

async fn build_star(
    app: Arc<control_plane::state::AppState>,
    wasm: Vec<u8>,
    spokes: usize,
) -> anyhow::Result<TopologyInfo> {
    let (module_id, policy) = prepare(&app, wasm).await?;
    let hub = create_cell(&app, &module_id, &policy).await?;
    let mut edge_count = 0;
    for _ in 0..spokes {
        let spoke = create_cell(&app, &module_id, &policy).await?;
        add_edge(&app, hub.clone(), spoke).await?;
        edge_count += 1;
    }
    Ok(TopologyInfo {
        description: format!("star: 1 hub + {spokes} spokes"),
        node_count: spokes + 1,
        edge_count,
    })
}

async fn build_chain(
    app: Arc<control_plane::state::AppState>,
    wasm: Vec<u8>,
    n: usize,
) -> anyhow::Result<TopologyInfo> {
    let (module_id, policy) = prepare(&app, wasm).await?;
    let mut cells = Vec::new();
    for _ in 0..n {
        cells.push(create_cell(&app, &module_id, &policy).await?);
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
