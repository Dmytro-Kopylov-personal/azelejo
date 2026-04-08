//! # viz-3d — Azulejos Three.js Visualizer
//!
//! Spins up a 5×5 WASM cell grid, starts a local HTTP server, and opens the
//! browser to a Three.js visualization with:
//!   • Glowing icosahedral cell nodes (bloom post-processing)
//!   • Animated directed edges with flowing energy particles
//!   • Color heat-map: blue (idle) → cyan → green → yellow → red (active)
//!   • Auto-tick mode with configurable speed
//!   • ASCII art header and live receipt log
//!
//! Run with:
//!   cargo run -p viz-3d

use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use axum::body::Body;
use axum::extract::State;
use axum::http::{Request, StatusCode, header};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use http_body_util::BodyExt;
use serde::Serialize;
use serde_json::{Value, json};
use tower::ServiceExt;

// ── WAT counter module ────────────────────────────────────────────────────────

fn counter_wasm() -> Vec<u8> {
    let output = r#"{"ops":[{"op":"increment","key":"count","delta":1}],"logs":["tick"]}"#;
    let len = output.len();
    let escaped = output.replace('\\', "\\\\").replace('"', "\\\"");
    let wat = format!(
        r#"(module
  (memory (export "memory") 2)
  (data (i32.const 0) "{escaped}")
  (func (export "alloc") (param i32) (result i32) i32.const 65536)
  (func (export "run")   (param i32) (param i32) (result i64) i64.const {len})
)"#
    );
    wat::parse_str(&wat).expect("counter WAT must compile")
}

// ── Shared viz state ──────────────────────────────────────────────────────────

struct VizState {
    app: Arc<control_plane::state::AppState>,
    /// grid[row][col] = cell_id string
    grid: Vec<Vec<String>>,
    /// Directed edges: (from_row, from_col, to_row, to_col)
    edges: Vec<(usize, usize, usize, usize)>,
}

// ── Grid-state response ───────────────────────────────────────────────────────

#[derive(Serialize)]
struct GridStateResponse {
    epoch: u64,
    rows: usize,
    cols: usize,
    cells: Vec<CellInfo>,
    edges: Vec<EdgeInfo>,
}

#[derive(Serialize)]
struct CellInfo {
    row: usize,
    col: usize,
    cell_id: String,
    count: i64,
}

#[derive(Serialize)]
struct EdgeInfo {
    from_row: usize,
    from_col: usize,
    to_row: usize,
    to_col: usize,
}

// ── Handlers ──────────────────────────────────────────────────────────────────

async fn serve_ui() -> Html<&'static str> {
    Html(UI_HTML)
}

async fn grid_state(State(viz): State<Arc<VizState>>) -> Json<GridStateResponse> {
    let epoch = viz.app.epoch.load(std::sync::atomic::Ordering::SeqCst);
    let mut cells = Vec::new();

    for (row, row_vec) in viz.grid.iter().enumerate() {
        for (col, cell_id) in row_vec.iter().enumerate() {
            let cid = azulejos_core::ids::CellId(
                uuid::Uuid::parse_str(cell_id).unwrap_or_default()
            );
            let count = match viz.app.state_store.load(&cid).await {
                Ok(state) => match state.data.get("count") {
                    Some(azulejos_core::state::StateValue::Int(n)) => *n,
                    _ => 0,
                },
                Err(_) => 0,
            };
            cells.push(CellInfo { row, col, cell_id: cell_id.clone(), count });
        }
    }

    let edges = viz
        .edges
        .iter()
        .map(|(fr, fc, tr, tc)| EdgeInfo {
            from_row: *fr,
            from_col: *fc,
            to_row: *tr,
            to_col: *tc,
        })
        .collect();

    Json(GridStateResponse { epoch, rows: 5, cols: 5, cells, edges })
}

async fn tick_step(State(viz): State<Arc<VizState>>) -> Response {
    let req = Request::builder()
        .method("POST")
        .uri("/tick")
        .header("content-type", "application/json")
        .body(Body::empty())
        .unwrap();

    let cp = control_plane::router::build(Arc::clone(&viz.app));
    match cp.oneshot(req).await {
        Ok(resp) => {
            let (parts, body) = resp.into_parts();
            let bytes = body.collect().await.unwrap_or_default().to_bytes();
            (parts.status, [(header::CONTENT_TYPE, "application/json")], bytes).into_response()
        }
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

// ── App setup ─────────────────────────────────────────────────────────────────

async fn setup_grid(
    app: Arc<control_plane::state::AppState>,
) -> (Vec<Vec<String>>, Vec<(usize, usize, usize, usize)>) {
    const ROWS: usize = 5;
    const COLS: usize = 5;

    let wasm = counter_wasm();

    // Upload module
    let mod_req = Request::builder()
        .method("POST")
        .uri("/modules")
        .header("content-type", "application/octet-stream")
        .body(Body::from(wasm))
        .unwrap();
    let cp = control_plane::router::build(Arc::clone(&app));
    let resp = cp.oneshot(mod_req).await.unwrap();
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let mod_json: Value = serde_json::from_slice(&body).unwrap();
    let module_id = mod_json["module_id"].as_str().unwrap().to_string();

    // Create cells
    let policy = azulejos_core::Policy::default_worker().unwrap();
    let mut grid: Vec<Vec<String>> = Vec::new();
    for row in 0..ROWS {
        let mut row_vec = Vec::new();
        for col in 0..COLS {
            let cp = control_plane::router::build(Arc::clone(&app));
            let payload = json!({
                "module_id": module_id,
                "role": "Worker",
                "policy": policy,
            });
            let req = Request::builder()
                .method("POST")
                .uri("/cells")
                .header("content-type", "application/json")
                .body(Body::from(payload.to_string()))
                .unwrap();
            let resp = cp.oneshot(req).await.unwrap();
            let body = resp.into_body().collect().await.unwrap().to_bytes();
            let cell_json: Value = serde_json::from_slice(&body)
                .unwrap_or_else(|e| panic!("cell create failed: {} — body: {:?}", e, String::from_utf8_lossy(&body)));
            let cell_id = cell_json["cell_id"].as_str().unwrap().to_string();
            row_vec.push(cell_id);
        }
        grid.push(row_vec);
    }

    // Wire edges: row-major DAG (each cell → right and down)
    let mut edges = Vec::new();
    for row in 0..ROWS {
        for col in 0..COLS {
            if col + 1 < COLS {
                edges.push((row, col, row, col + 1));
            }
            if row + 1 < ROWS {
                edges.push((row, col, row + 1, col));
            }
        }
    }

    for (from_row, from_col, to_row, to_col) in &edges {
        let from_id = &grid[*from_row][*from_col];
        let to_id = &grid[*to_row][*to_col];
        let cp = control_plane::router::build(Arc::clone(&app));
        let payload = json!({
            "from": from_id,
            "to": to_id,
            "kind": {
                "type": "message_channel",
                "channels": ["tick"],
                "direction": "Unidirectional"
            }
        });
        let req = Request::builder()
            .method("POST")
            .uri("/graph/edges")
            .header("content-type", "application/json")
            .body(Body::from(payload.to_string()))
            .unwrap();
        let _ = cp.oneshot(req).await;
    }

    (grid, edges)
}

// ── Main ──────────────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter("warn")
        .init();

    println!();
    println!("╔══════════════════════════════════════════════════════╗");
    println!("║   ⬡  AZULEJOS  —  3D  CELL  GRAPH  VISUALIZER  ⬡   ║");
    println!("╚══════════════════════════════════════════════════════╝");
    println!();
    println!("  Setting up in-memory cell grid...");

    let conn = rusqlite::Connection::open(":memory:")?;
    state_store::schema::apply_schema(&conn)?;
    audit::schema::apply_schema(&conn)?;
    graph::schema::apply_schema(&conn)?;
    let conn = Arc::new(std::sync::Mutex::new(conn));

    let app_state = Arc::new(control_plane::state::AppState {
        runtime:       Arc::new(runtime::engine::WasmtimeEngine::new()?),
        state_store:   Arc::new(state_store::SqliteStateStore::new(Arc::clone(&conn))),
        module_store:  Arc::new(runtime::module_store::InMemoryModuleStore::new()),
        cell_registry: Arc::new(state_store::SqliteCellRegistry::new(Arc::clone(&conn))),
        graph:         Arc::new(graph::store::SqlitePetgraphStore::new(Arc::clone(&conn))?),
        messaging:     Arc::new(messaging::mailbox::InProcessMessaging::new()),
        audit:         Arc::new(audit::sqlite::SqliteAuditLog::new(Arc::clone(&conn))),
        epoch:         Arc::new(AtomicU64::new(0)),
        tick_lock:     Arc::new(tokio::sync::Mutex::new(())),
    });

    println!("  Creating 5×5 WASM cells + 40 directed edges...");
    let (grid, edges) = setup_grid(Arc::clone(&app_state)).await;
    println!("  ✅  25 cells ready, grid wired");

    let viz = Arc::new(VizState {
        app: Arc::clone(&app_state),
        grid,
        edges,
    });

    let router = Router::new()
        .route("/", get(serve_ui))
        .route("/grid-state", get(grid_state))
        .route("/tick", post(tick_step))
        .with_state(viz);

    let port = 7777u16;
    let addr = format!("127.0.0.1:{port}");
    println!();
    println!("  ┌─────────────────────────────────────────────────┐");
    println!("  │  Server ready → http://localhost:{port}           │");
    println!("  │  Opening browser...                             │");
    println!("  │  Press Ctrl+C to stop                           │");
    println!("  └─────────────────────────────────────────────────┘");
    println!();

    // Open browser after a brief delay
    tokio::spawn(async move {
        tokio::time::sleep(tokio::time::Duration::from_millis(600)).await;
        let _ = std::process::Command::new("open")
            .arg(format!("http://localhost:{port}"))
            .spawn();
    });

    let listener = tokio::net::TcpListener::bind(&addr).await?;
    axum::serve(listener, router).await?;
    Ok(())
}

// ── Embedded Three.js UI ──────────────────────────────────────────────────────

static UI_HTML: &str = r#"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>AZULEJOS — Cell Graph Visualizer</title>
<style>
  * { margin: 0; padding: 0; box-sizing: border-box; }
  body { background: #000; overflow: hidden; font-family: 'Courier New', monospace; color: #0ff; }
  #canvas-container { position: fixed; inset: 0; }

  #header {
    position: fixed; top: 0; left: 0; right: 0; z-index: 10;
    background: linear-gradient(180deg, rgba(0,0,0,0.95) 0%, transparent 100%);
    padding: 12px 20px 24px;
    pointer-events: none;
  }
  #ascii-title {
    font-size: 11px; line-height: 1.2;
    color: #0ff; text-shadow: 0 0 10px #0ff, 0 0 20px #0ff;
    white-space: pre;
    letter-spacing: 1px;
  }

  #hud {
    position: fixed; bottom: 0; left: 0; right: 0; z-index: 10;
    background: linear-gradient(0deg, rgba(0,0,0,0.95) 0%, transparent 100%);
    padding: 24px 20px 16px;
    display: flex; align-items: flex-end; gap: 20px;
  }

  #controls {
    display: flex; align-items: center; gap: 12px;
    pointer-events: all;
  }
  .btn {
    background: transparent; border: 1px solid #0ff; color: #0ff;
    padding: 6px 16px; cursor: pointer; font-family: inherit; font-size: 13px;
    text-transform: uppercase; letter-spacing: 2px;
    transition: all 0.2s;
    text-shadow: 0 0 8px #0ff;
    box-shadow: 0 0 8px rgba(0,255,255,0.2);
  }
  .btn:hover { background: rgba(0,255,255,0.15); box-shadow: 0 0 16px rgba(0,255,255,0.5); }
  .btn.active { background: rgba(0,255,255,0.2); border-color: #ff0; color: #ff0;
    text-shadow: 0 0 8px #ff0; box-shadow: 0 0 12px rgba(255,255,0,0.4); }

  #speed-label { font-size: 12px; color: #888; }
  #speed-slider {
    -webkit-appearance: none; width: 100px; height: 2px;
    background: #0ff; outline: none; opacity: 0.8;
  }
  #speed-slider::-webkit-slider-thumb {
    -webkit-appearance: none; width: 12px; height: 12px;
    border-radius: 50%; background: #0ff; cursor: pointer;
    box-shadow: 0 0 6px #0ff;
  }

  #epoch-display {
    font-size: 28px; font-weight: bold; letter-spacing: 4px;
    color: #ff0; text-shadow: 0 0 20px #ff0, 0 0 40px #ff0;
    margin-left: auto;
  }
  #epoch-label { font-size: 10px; color: #888; letter-spacing: 3px; }

  #log-panel {
    position: fixed; right: 0; top: 100px; bottom: 80px; width: 280px; z-index: 10;
    background: rgba(0,0,0,0.7); border-left: 1px solid rgba(0,255,255,0.2);
    padding: 12px; overflow: hidden;
    pointer-events: none;
  }
  #log-title { font-size: 10px; color: #0ff; letter-spacing: 3px; margin-bottom: 8px;
    text-shadow: 0 0 8px #0ff; }
  #log-entries { font-size: 10px; line-height: 1.6; color: #0a0; overflow: hidden; }
  .log-entry { border-bottom: 1px solid rgba(0,255,0,0.1); padding: 3px 0;
    animation: fadeIn 0.3s ease; }
  .log-epoch { color: #ff0; }
  .log-cell { color: #0ff; }
  .log-digest { color: #0a0; font-size: 9px; }

  #color-legend {
    position: fixed; left: 20px; top: 50%; transform: translateY(-50%);
    z-index: 10; pointer-events: none;
  }
  .legend-item { display: flex; align-items: center; gap: 8px; margin: 4px 0; font-size: 10px; color: #666; }
  .legend-dot { width: 10px; height: 10px; border-radius: 50%; }

  @keyframes fadeIn { from { opacity: 0; transform: translateY(-4px); } to { opacity: 1; } }
</style>
</head>
<body>

<div id="canvas-container"></div>

<div id="header">
  <pre id="ascii-title">
  █████╗ ███████╗██╗   ██╗██╗     ███████╗     ██╗ ██████╗ ███████╗
 ██╔══██╗╚══███╔╝██║   ██║██║     ██╔════╝     ██║██╔═══██╗██╔════╝
 ███████║  ███╔╝ ██║   ██║██║     █████╗       ██║██║   ██║███████╗
 ██╔══██║ ███╔╝  ██║   ██║██║     ██╔══╝  ██   ██║██║   ██║╚════██║
 ██║  ██║███████╗╚██████╔╝███████╗███████╗╚█████╔╝╚██████╔╝███████║
 ╚═╝  ╚═╝╚══════╝ ╚═════╝ ╚══════╝╚══════╝ ╚════╝  ╚═════╝ ╚══════╝
         ATTESTED CELLULAR GRAPH RUNTIME  ·  WASM CELLS  ·  BLOOM</pre>
</div>

<div id="hud">
  <div id="controls">
    <button class="btn" id="btn-tick" onclick="doTick()">⚡ TICK</button>
    <button class="btn" id="btn-auto" onclick="toggleAuto()">▶ AUTO</button>
    <span id="speed-label">SPEED</span>
    <input type="range" id="speed-slider" min="1" max="10" value="3">
    <button class="btn" id="btn-orbit" onclick="toggleOrbit()">⟲ ORBIT</button>
  </div>
  <div style="margin-left:auto; text-align:right">
    <div id="epoch-label">EPOCH</div>
    <div id="epoch-display">0</div>
  </div>
</div>

<div id="log-panel">
  <div id="log-title">◈ AUDIT STREAM</div>
  <div id="log-entries"></div>
</div>

<div id="color-legend">
  <div style="font-size:10px;color:#444;margin-bottom:6px;letter-spacing:2px">COUNT</div>
  <div class="legend-item"><div class="legend-dot" style="background:#1a44ff;box-shadow:0 0 6px #1a44ff"></div> 0</div>
  <div class="legend-item"><div class="legend-dot" style="background:#00ffff;box-shadow:0 0 6px #0ff"></div> 1-3</div>
  <div class="legend-item"><div class="legend-dot" style="background:#00ff66;box-shadow:0 0 6px #0f6"></div> 4-7</div>
  <div class="legend-item"><div class="legend-dot" style="background:#ffff00;box-shadow:0 0 6px #ff0"></div> 8-15</div>
  <div class="legend-item"><div class="legend-dot" style="background:#ff4400;box-shadow:0 0 6px #f40"></div> 16+</div>
</div>

<script type="importmap">
{
  "imports": {
    "three": "https://cdn.jsdelivr.net/npm/three@0.160.0/build/three.module.js",
    "three/addons/": "https://cdn.jsdelivr.net/npm/three@0.160.0/examples/jsm/"
  }
}
</script>

<script type="module">
import * as THREE from 'three';
import { OrbitControls } from 'three/addons/controls/OrbitControls.js';
import { EffectComposer } from 'three/addons/postprocessing/EffectComposer.js';
import { RenderPass } from 'three/addons/postprocessing/RenderPass.js';
import { UnrealBloomPass } from 'three/addons/postprocessing/UnrealBloomPass.js';

// ── Scene setup ─────────────────────────────────────────────────────────────

const container = document.getElementById('canvas-container');
const W = window.innerWidth, H = window.innerHeight;

const renderer = new THREE.WebGLRenderer({ antialias: true });
renderer.setSize(W, H);
renderer.setPixelRatio(window.devicePixelRatio);
renderer.toneMapping = THREE.ACESFilmicToneMapping;
renderer.toneMappingExposure = 1.0;
container.appendChild(renderer.domElement);

const scene = new THREE.Scene();
scene.background = new THREE.Color(0x000408);
scene.fog = new THREE.FogExp2(0x000408, 0.04);

const camera = new THREE.PerspectiveCamera(60, W / H, 0.1, 200);
camera.position.set(0, 8, 22);
camera.lookAt(0, 0, 0);

// Bloom post-processing
const composer = new EffectComposer(renderer);
composer.addPass(new RenderPass(scene, camera));
const bloom = new UnrealBloomPass(
  new THREE.Vector2(W, H),
  1.2,   // strength
  0.5,   // radius
  0.15   // threshold
);
composer.addPass(bloom);

// OrbitControls
const controls = new OrbitControls(camera, renderer.domElement);
controls.enableDamping = true;
controls.dampingFactor = 0.05;
controls.target.set(0, 0, 0);
controls.autoRotate = true;
controls.autoRotateSpeed = 0.4;

// Lights
const ambient = new THREE.AmbientLight(0x001122, 2.0);
scene.add(ambient);
const pointLight = new THREE.PointLight(0x0088ff, 3, 50);
pointLight.position.set(0, 10, 5);
scene.add(pointLight);

// ── Starfield ───────────────────────────────────────────────────────────────

const starGeo = new THREE.BufferGeometry();
const starCount = 1200;
const starPos = new Float32Array(starCount * 3);
for (let i = 0; i < starCount * 3; i++) {
  starPos[i] = (Math.random() - 0.5) * 200;
}
starGeo.setAttribute('position', new THREE.BufferAttribute(starPos, 3));
const starMat = new THREE.PointsMaterial({ color: 0xffffff, size: 0.15, sizeAttenuation: true });
scene.add(new THREE.Points(starGeo, starMat));

// Subtle grid of floating dust particles
const dustGeo = new THREE.BufferGeometry();
const dustCount = 300;
const dustPos = new Float32Array(dustCount * 3);
for (let i = 0; i < dustCount; i++) {
  dustPos[i*3]   = (Math.random() - 0.5) * 30;
  dustPos[i*3+1] = (Math.random() - 0.5) * 15;
  dustPos[i*3+2] = (Math.random() - 0.5) * 20;
}
dustGeo.setAttribute('position', new THREE.BufferAttribute(dustPos, 3));
const dustMat = new THREE.PointsMaterial({ color: 0x004466, size: 0.08, transparent: true, opacity: 0.6 });
scene.add(new THREE.Points(dustGeo, dustMat));

// ── Colour utility ───────────────────────────────────────────────────────────

function countToColor(count) {
  if (count === 0) return new THREE.Color(0x1a44ff);
  if (count <= 3)  return new THREE.Color(0x00ccff);
  if (count <= 7)  return new THREE.Color(0x00ff88);
  if (count <= 15) return new THREE.Color(0xffee00);
  return new THREE.Color(0xff4400);
}

function countToIntensity(count) {
  return 0.4 + Math.min(count * 0.12, 2.0);
}

// ── Build cell nodes ─────────────────────────────────────────────────────────

const ROWS = 5, COLS = 5;
const SPACING = 3.2;
const nodes = []; // [{mesh, wire, row, col, count, tickAnim, label}]

const nodeGeo = new THREE.IcosahedronGeometry(0.38, 2);
const edgeGeo = new THREE.EdgesGeometry(new THREE.IcosahedronGeometry(0.40, 2));

for (let r = 0; r < ROWS; r++) {
  for (let c = 0; c < COLS; c++) {
    const x = (c - (COLS-1)/2) * SPACING;
    const y = ((ROWS-1)/2 - r) * SPACING;
    const z = (Math.random() - 0.5) * 0.6;

    // Core sphere
    const mat = new THREE.MeshStandardMaterial({
      color: 0x001133,
      emissive: new THREE.Color(0x1a44ff),
      emissiveIntensity: 0.5,
      metalness: 0.4,
      roughness: 0.3,
    });
    const mesh = new THREE.Mesh(nodeGeo, mat);
    mesh.position.set(x, y, z);
    scene.add(mesh);

    // Wireframe cage
    const wireMat = new THREE.LineBasicMaterial({
      color: 0x0099ff, transparent: true, opacity: 0.35
    });
    const wire = new THREE.LineSegments(edgeGeo, wireMat);
    wire.position.set(x, y, z);
    scene.add(wire);

    // HTML label
    const label = document.createElement('div');
    label.style.cssText = `
      position: fixed; pointer-events: none; z-index: 5;
      font-family: 'Courier New', monospace; font-size: 10px;
      color: rgba(0,255,255,0.7); text-shadow: 0 0 6px #0ff;
      text-align: center; white-space: pre; line-height: 1.3;
    `;
    label.textContent = `[${r},${c}]\n0`;
    document.body.appendChild(label);

    nodes.push({ mesh, wire, row: r, col: c, count: 0, tickAnim: 0, prevCount: 0, label });
  }
}

// ── Build directed edges ─────────────────────────────────────────────────────

const edgeLines = [];

function addEdge(r1, c1, r2, c2) {
  const n1 = nodes[r1 * COLS + c1];
  const n2 = nodes[r2 * COLS + c2];
  const p1 = n1.mesh.position;
  const p2 = n2.mesh.position;

  const dir = new THREE.Vector3().subVectors(p2, p1);
  const len = dir.length();
  dir.normalize();

  // Offset start/end so line doesn't overlap node sphere
  const start = p1.clone().addScaledVector(dir, 0.45);
  const end   = p2.clone().addScaledVector(dir, -0.55);

  const points = [start, end];
  const geo = new THREE.BufferGeometry().setFromPoints(points);
  const mat = new THREE.LineBasicMaterial({
    color: 0x003366, transparent: true, opacity: 0.5
  });
  const line = new THREE.Line(geo, mat);
  scene.add(line);

  // Arrow head at the end
  const arrowLen = 0.25;
  const arrowBase = end.clone().addScaledVector(dir, -arrowLen);
  const perp = new THREE.Vector3(-dir.y, dir.x, 0).normalize().multiplyScalar(0.12);
  const arrowPts = [
    arrowBase.clone().add(perp), end.clone(),
    arrowBase.clone().sub(perp), end.clone(),
  ];
  const arrowGeo = new THREE.BufferGeometry().setFromPoints(arrowPts);
  const arrowMat = new THREE.LineBasicMaterial({ color: 0x0055aa, transparent: true, opacity: 0.6 });
  const arrow = new THREE.LineSegments(arrowGeo, arrowMat);
  scene.add(arrow);

  edgeLines.push({ line, arrow, mat, arrowMat, r1, c1, r2, c2, flashAnim: 0 });
}

// Row-major DAG: right + down
for (let r = 0; r < ROWS; r++) {
  for (let c = 0; c < COLS; c++) {
    if (c + 1 < COLS) addEdge(r, c, r, c + 1);
    if (r + 1 < ROWS) addEdge(r, c, r + 1, c);
  }
}

// ── Label 3D → 2D projection ─────────────────────────────────────────────────

const tempV = new THREE.Vector3();
function updateLabels() {
  for (const n of nodes) {
    tempV.copy(n.mesh.position);
    tempV.project(camera);
    const x = (tempV.x *  0.5 + 0.5) * window.innerWidth;
    const y = (tempV.y * -0.5 + 0.5) * window.innerHeight;
    n.label.style.left = (x - 18) + 'px';
    n.label.style.top  = (y + 22) + 'px';
    n.label.textContent = `[${n.row},${n.col}]\n${n.count}`;
    const col = countToColor(n.count);
    n.label.style.color = `rgb(${(col.r*255)|0},${(col.g*255)|0},${(col.b*255)|0})`;
  }
}

// ── State polling ────────────────────────────────────────────────────────────

let currentEpoch = 0;

async function refreshState() {
  try {
    const res = await fetch('/grid-state');
    const data = await res.json();

    document.getElementById('epoch-display').textContent = String(data.epoch).padStart(4, '0');
    currentEpoch = data.epoch;

    for (const cell of data.cells) {
      const n = nodes[cell.row * COLS + cell.col];
      if (cell.count !== n.count) {
        n.prevCount = n.count;
        n.count = cell.count;
        n.tickAnim = 0.7; // trigger bounce
        // Update material color
        const c = countToColor(cell.count);
        n.mesh.material.emissive.copy(c);
        n.mesh.material.emissiveIntensity = countToIntensity(cell.count);
        n.wire.material.color.copy(c);
      }
    }
  } catch(e) { /* server might be busy */ }
}

// ── Tick ─────────────────────────────────────────────────────────────────────

let ticking = false;

window.doTick = async function() {
  if (ticking) return;
  ticking = true;
  document.getElementById('btn-tick').textContent = '⏳ TICKING...';

  try {
    const res = await fetch('/tick', { method: 'POST' });
    const data = await res.json();

    // Flash edges in topo order (front-to-back wave)
    let delay = 0;
    for (const edge of edgeLines) {
      setTimeout(() => {
        edge.flashAnim = 1.0;
        edge.mat.color.setHex(0x00ffff);
        edge.arrowMat.color.setHex(0x00ffff);
      }, delay);
      delay += 18;
    }
    setTimeout(() => flashEdgesOff(), delay + 400);

    await refreshState();
    addToLog(data);
  } catch(e) {}

  document.getElementById('btn-tick').textContent = '⚡ TICK';
  ticking = false;
};

function flashEdgesOff() {
  for (const e of edgeLines) {
    e.mat.color.setHex(0x003366);
    e.arrowMat.color.setHex(0x0055aa);
    e.flashAnim = 0;
  }
}

// ── Auto-tick ────────────────────────────────────────────────────────────────

let autoTimer = null;

window.toggleAuto = function() {
  const btn = document.getElementById('btn-auto');
  if (autoTimer) {
    clearInterval(autoTimer);
    autoTimer = null;
    btn.classList.remove('active');
    btn.textContent = '▶ AUTO';
  } else {
    const speed = parseInt(document.getElementById('speed-slider').value);
    const interval = Math.round(2200 / speed);
    autoTimer = setInterval(() => window.doTick(), interval);
    btn.classList.add('active');
    btn.textContent = '⏸ AUTO';
  }
};

document.getElementById('speed-slider').addEventListener('input', function() {
  if (autoTimer) {
    clearInterval(autoTimer);
    const speed = parseInt(this.value);
    const interval = Math.round(2200 / speed);
    autoTimer = setInterval(() => window.doTick(), interval);
  }
});

window.toggleOrbit = function() {
  controls.autoRotate = !controls.autoRotate;
  const btn = document.getElementById('btn-orbit');
  btn.classList.toggle('active', controls.autoRotate);
};

// ── Audit log ────────────────────────────────────────────────────────────────

const MAX_LOG = 14;
const logEntries = [];

function addToLog(tickResp) {
  if (!tickResp || !tickResp.results) return;
  const epoch = tickResp.epoch;
  for (const r of tickResp.results.slice(0, 3)) {
    if (r.skipped) continue;
    const tid = r.transition_id || '';
    const short = tid.length > 8 ? tid.slice(0,8)+'…' : tid;
    logEntries.unshift({ epoch, cell: r.cell_id.slice(0,8), tid: short });
    if (logEntries.length > MAX_LOG) logEntries.pop();
  }
  renderLog();
}

function renderLog() {
  const el = document.getElementById('log-entries');
  el.innerHTML = logEntries.map(e => `
    <div class="log-entry">
      <span class="log-epoch">ep:${String(e.epoch).padStart(3,'0')}</span>
      <span class="log-cell"> cell:${e.cell}</span>
      <br><span class="log-digest">↳ tx:${e.tid}</span>
    </div>
  `).join('');
}

// ── Animation loop ───────────────────────────────────────────────────────────

const clock = new THREE.Clock();
let frameCount = 0;

function animate() {
  requestAnimationFrame(animate);
  const t = clock.getElapsedTime();
  frameCount++;

  // Poll state every 30 frames
  if (frameCount % 30 === 0) refreshState();

  // Animate nodes
  for (let i = 0; i < nodes.length; i++) {
    const n = nodes[i];
    const pulse = 0.85 + 0.15 * Math.sin(t * 1.8 + i * 0.7);
    n.mesh.material.emissiveIntensity = countToIntensity(n.count) * pulse;

    if (n.tickAnim > 0.01) {
      const s = 1 + n.tickAnim * 0.55;
      n.mesh.scale.setScalar(s);
      n.wire.scale.setScalar(s + 0.05);
      n.tickAnim *= 0.82;
    } else {
      n.tickAnim = 0;
      n.mesh.scale.setScalar(1);
      n.wire.scale.setScalar(1);
    }

    // Slowly rotate wireframe cages
    n.wire.rotation.x = t * 0.18 + i * 0.3;
    n.wire.rotation.y = t * 0.22 + i * 0.2;
  }

  // Animate edge flash decay
  for (const e of edgeLines) {
    if (e.flashAnim > 0) {
      e.flashAnim *= 0.93;
      const v = e.flashAnim;
      e.mat.opacity        = 0.5 + v * 0.5;
      e.arrowMat.opacity   = 0.6 + v * 0.4;
    }
  }

  // Drift dust
  const pos = dustGeo.attributes.position.array;
  for (let i = 0; i < dustCount; i++) {
    pos[i*3+1] += 0.002;
    if (pos[i*3+1] > 8) pos[i*3+1] = -8;
  }
  dustGeo.attributes.position.needsUpdate = true;

  controls.update();
  updateLabels();
  composer.render();
}

// ── Init ─────────────────────────────────────────────────────────────────────

window.addEventListener('resize', () => {
  camera.aspect = window.innerWidth / window.innerHeight;
  camera.updateProjectionMatrix();
  renderer.setSize(window.innerWidth, window.innerHeight);
  composer.setSize(window.innerWidth, window.innerHeight);
});

refreshState();
animate();
</script>
</body>
</html>"#;
