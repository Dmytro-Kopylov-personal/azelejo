//! # viz-terminal — Azulejos Terminal Visualizer
//!
//! Terminal (TUI) alternative to viz-3d. Same in-process engine, ratatui UI.
//!
//! ## Keyboard
//!
//! - `T` / `Enter` — single tick
//! - `A` — toggle auto-tick
//! - `+` / `-` — change auto-tick speed
//! - `Q` / `Esc` — quit
//! - `Space` / `V` — toggle History mode (epoch timeline)
//! - `←` / `H` — step back one epoch (in History mode)
//! - `→` / `L` — step forward one epoch / back to Live
//! - `Tab` — cycle right panel in Live mode: tick log, server tick-history, mailbox
//!
//! ## Topology (same as viz-3d)
//!
//! - `TOPOLOGY=grid[:RxC]` (default grid:5x5)
//! - `TOPOLOGY=ring[:N]`
//! - `TOPOLOGY=star[:N]`
//! - `TOPOLOGY=chain[:N]`
//! - `TOPOLOGY=watchdog[:N]` (default 3 workers)
//! - `TOPOLOGY=assembly-line[:N]` (default 3 stages)

mod topology;

use azulejos_core::ids::CellId;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use crossterm::{
    event::{self, DisableMouseCapture, EnableMouseCapture, Event, KeyCode, KeyEvent},
    execute,
    terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen},
};
use ratatui::{
    backend::CrosstermBackend,
    layout::{Constraint, Direction, Layout},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Cell, Paragraph, Row, Table, TableState},
    Frame, Terminal,
};

// ── WAT modules ───────────────────────────────────────────────────────────────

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

fn logger_wasm() -> Vec<u8> {
    let output = r#"{"ops":[],"logs":["observed tick"]}"#;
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
    wat::parse_str(&wat).expect("logger WAT must compile")
}

// ── Node record ───────────────────────────────────────────────────────────────

#[derive(Clone)]
struct NodeRecord {
    /// Full UUID for mailbox / tracing lookups.
    full_id: String,
    id: String,
    role: String,
    status: String,
    mailbox_len: usize,
    state_summary: String,
}

// ── Log entry ─────────────────────────────────────────────────────────────────

#[derive(Clone)]
struct LogEntry {
    epoch: u64,
    cell_short: String,
    status: String,
}

// ── Epoch timeline ────────────────────────────────────────────────────────────

#[derive(Clone)]
struct EpochSummary {
    epoch: u64,
    cells: Vec<CellExecRecord>,
}

#[derive(Clone)]
struct CellExecRecord {
    order: usize,
    cell_short: String,
    status: String,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LiveRightPanel {
    /// Rolling tick invocation log for this session.
    TickLog,
    /// Backend `tick_history` ring buffer (canonical server summaries).
    ServerTicks,
    /// Non-consuming mailbox peek for selected cell (`GET /mailbox` analogue).
    Mailbox,
}

#[derive(Clone, PartialEq)]
enum ViewMode {
    Live,
    History,
}

// ── TUI app ───────────────────────────────────────────────────────────────────

struct TuiApp {
    app_state: Arc<control_plane::state::AppState>,
    nodes: Vec<NodeRecord>,
    logs: Vec<LogEntry>,
    history: Vec<EpochSummary>,
    view_mode: ViewMode,
    live_right: LiveRightPanel,
    server_tick_lines: Vec<String>,
    mailbox_lines: Vec<String>,
    history_offset: usize,
    epoch: u64,
    table_state: TableState,
    auto_tick: bool,
    tick_speed: u8,
    last_tick: Option<Instant>,
    ticking: bool,
}

impl TuiApp {
    async fn refresh_nodes(&mut self) {
        self.epoch = self
            .app_state
            .epoch
            .load(std::sync::atomic::Ordering::SeqCst);
        self.refresh_server_tick_summaries().await;
        let Ok(cells) = self.app_state.cell_registry.list().await else {
            return;
        };

        let state_futs: Vec<_> = cells
            .iter()
            .map(|c| self.app_state.state_store.load(&c.id))
            .collect();
        let mbox_futs: Vec<_> = cells
            .iter()
            .map(|c| self.app_state.messaging.mailbox_len(&c.id))
            .collect();
        let (state_results, mbox_results) = tokio::join!(
            futures::future::join_all(state_futs),
            futures::future::join_all(mbox_futs),
        );

        self.nodes = cells
            .into_iter()
            .zip(state_results)
            .zip(mbox_results)
            .map(|((cell, state_r), mbox_r)| {
                let state_summary = match state_r {
                    Ok(s) => {
                        let count = s
                            .data
                            .get("count")
                            .map(|v| format!("{v:?}"))
                            .unwrap_or_else(|| "-".to_string());
                        format!("count={count}")
                    }
                    Err(_) => "-".to_string(),
                };
                let id_str = cell.id.0.to_string();
                NodeRecord {
                    full_id: id_str.clone(),
                    id: id_str[..8.min(id_str.len())].to_string(),
                    role: format!("{:?}", cell.role),
                    status: format!("{:?}", cell.status),
                    mailbox_len: mbox_r.unwrap_or(0),
                    state_summary,
                }
            })
            .collect();
    }

    async fn refresh_server_tick_summaries(&mut self) {
        let hist = self.app_state.tick_history.lock().await;
        self.server_tick_lines = hist
            .latest(32)
            .into_iter()
            .map(|r| {
                let ok = r
                    .cell_results
                    .iter()
                    .filter(|c| !c.skipped && !c.failed)
                    .count();
                let skips = r.cell_results.iter().filter(|c| c.skipped).count();
                format!(
                    "ep:{:04} ok:{} skip:{} drops:{}",
                    r.epoch,
                    ok,
                    skips,
                    r.dropped_messages.len()
                )
            })
            .collect();
    }

    async fn refresh_mailbox_for_selection(&mut self) {
        self.mailbox_lines.clear();
        let Some(sel) = self.table_state.selected() else {
            self.mailbox_lines.push("(select a row)".to_string());
            return;
        };
        let Some(rec) = self.nodes.get(sel) else {
            return;
        };
        let Ok(uuid) = uuid::Uuid::parse_str(&rec.full_id) else {
            self.mailbox_lines.push("(bad cell uuid)".to_string());
            return;
        };
        let cell_id = CellId(uuid);
        let Ok(msgs) = self.app_state.messaging.mailbox_snapshot(&cell_id).await else {
            self.mailbox_lines.push("(mailbox read error)".to_string());
            return;
        };
        if msgs.is_empty() {
            self.mailbox_lines.push("(empty mailbox)".to_string());
            return;
        }
        for m in msgs.into_iter().take(16) {
            self.mailbox_lines.push(format!(
                "{:?} from:{} {}b",
                m.channel_id,
                m.from.0.to_string().chars().take(8).collect::<String>(),
                m.payload.len(),
            ));
        }
    }

    async fn do_tick(&mut self) {
        if self.ticking {
            return;
        }
        self.ticking = true;
        let result = control_plane::handlers::tick::advance_tick(axum::extract::State(Arc::clone(
            &self.app_state,
        )))
        .await;
        self.ticking = false;

        match result {
            Ok(axum::Json(data)) => {
                self.epoch = data.epoch;
                let mut exec_records = Vec::new();
                let mut order = 1usize;
                for r in &data.results {
                    if r.skipped {
                        continue;
                    }
                    let cell_short = r.cell_id[..8.min(r.cell_id.len())].to_string();
                    self.logs.insert(
                        0,
                        LogEntry {
                            epoch: self.epoch,
                            cell_short: cell_short.clone(),
                            status: r.status.clone(),
                        },
                    );
                    exec_records.push(CellExecRecord {
                        order,
                        cell_short,
                        status: r.status.clone(),
                    });
                    order += 1;
                }
                if self.logs.len() > 50 {
                    self.logs.truncate(50);
                }
                if !exec_records.is_empty() {
                    self.history.insert(
                        0,
                        EpochSummary {
                            epoch: self.epoch,
                            cells: exec_records,
                        },
                    );
                    if self.history.len() > 200 {
                        self.history.truncate(200);
                    }
                }
            }
            Err(_) => {
                self.logs.insert(
                    0,
                    LogEntry {
                        epoch: self.epoch,
                        cell_short: "ERROR".to_string(),
                        status: "tick failed".to_string(),
                    },
                );
            }
        }
        self.refresh_nodes().await;
    }
}

// ── Drawing ───────────────────────────────────────────────────────────────────

fn draw(f: &mut Frame, app: &mut TuiApp) {
    let area = f.area();

    let outer = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Min(0),
            Constraint::Length(3),
        ])
        .split(area);

    // Header
    let auto_indicator = if app.view_mode == ViewMode::History {
        format!(
            "◄ HISTORY ep:{:04} ►",
            app.history
                .get(app.history_offset)
                .map(|e| e.epoch)
                .unwrap_or(0)
        )
    } else if app.auto_tick {
        let live = match app.live_right {
            LiveRightPanel::TickLog => "LOG",
            LiveRightPanel::ServerTicks => "Ticks",
            LiveRightPanel::Mailbox => "Mailbox",
        };
        format!("▶ AUTO  spd:{} [{}]", app.tick_speed, live)
    } else {
        let live = match app.live_right {
            LiveRightPanel::TickLog => "LOG",
            LiveRightPanel::ServerTicks => "Ticks",
            LiveRightPanel::Mailbox => "Mailbox",
        };
        format!("  IDLE  spd:{} [{}]", app.tick_speed, live)
    };
    let header_text = format!(
        " ⬡ AZULEJOS TERMINAL VISUALIZER   epoch: {:04}   {} ",
        app.epoch, auto_indicator
    );
    let header = Paragraph::new(header_text)
        .style(
            Style::default()
                .fg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        )
        .block(
            Block::default()
                .borders(Borders::ALL)
                .border_style(Style::default().fg(Color::DarkGray)),
        );
    f.render_widget(header, outer[0]);

    // Body: cells table (left) + log (right)
    let body = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(65), Constraint::Percentage(35)])
        .split(outer[1]);

    // Cells table
    let header_cells = ["ID", "ROLE", "STATUS", "MBOX", "STATE"].iter().map(|h| {
        Cell::from(*h).style(
            Style::default()
                .fg(Color::DarkGray)
                .add_modifier(Modifier::BOLD),
        )
    });
    let header_row = Row::new(header_cells).height(1);

    let rows: Vec<Row> = app
        .nodes
        .iter()
        .map(|n| {
            let status_color = match n.status.as_str() {
                "Idle" => Color::Blue,
                "Running" => Color::Green,
                "Suspended" => Color::Yellow,
                "Failed" => Color::Red,
                "Terminated" => Color::DarkGray,
                _ => Color::White,
            };
            let role_color = match n.role.as_str() {
                "Worker" => Color::Blue,
                "Gateway" => Color::Yellow,
                "Supervisor" => Color::Magenta,
                "Sensor" => Color::Green,
                "Actuator" => Color::LightRed,
                _ => Color::White,
            };
            Row::new(vec![
                Cell::from(n.id.clone()).style(Style::default().fg(Color::DarkGray)),
                Cell::from(n.role.clone()).style(Style::default().fg(role_color)),
                Cell::from(n.status.clone()).style(Style::default().fg(status_color)),
                Cell::from(n.mailbox_len.to_string()).style(if n.mailbox_len > 0 {
                    Style::default().fg(Color::Cyan)
                } else {
                    Style::default().fg(Color::DarkGray)
                }),
                Cell::from(n.state_summary.clone()).style(Style::default().fg(Color::DarkGray)),
            ])
        })
        .collect();

    let node_count = app.nodes.len();
    let table = Table::new(
        rows,
        [
            Constraint::Length(10),
            Constraint::Length(12),
            Constraint::Length(12),
            Constraint::Length(6),
            Constraint::Min(0),
        ],
    )
    .header(header_row)
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title(format!(" CELLS ({node_count}) "))
            .border_style(Style::default().fg(Color::DarkGray))
            .title_style(Style::default().fg(Color::Cyan)),
    )
    .highlight_style(Style::default().add_modifier(Modifier::REVERSED));
    f.render_stateful_widget(table, body[0], &mut app.table_state);

    // Right panel: TICK LOG (Live) or TIMELINE (History)
    if app.view_mode == ViewMode::History {
        let mut timeline_lines: Vec<Line> = Vec::new();

        if let Some(summary) = app.history.get(app.history_offset) {
            timeline_lines.push(Line::from(vec![Span::styled(
                format!(
                    "epoch: {:04}  ({} cells ran)",
                    summary.epoch,
                    summary.cells.len()
                ),
                Style::default()
                    .fg(Color::Yellow)
                    .add_modifier(Modifier::BOLD),
            )]));
            timeline_lines.push(Line::from(""));
            for rec in &summary.cells {
                let status_lower = rec.status.to_ascii_lowercase();
                let status_color = if status_lower == "ok" || status_lower.contains("success") {
                    Color::Green
                } else if status_lower.contains("fail")
                    || status_lower.contains("error")
                    || status_lower.contains("panic")
                    || status_lower.contains("limit")
                {
                    Color::Red
                } else {
                    Color::DarkGray
                };
                timeline_lines.push(Line::from(vec![
                    Span::styled(
                        format!("#{:<3} ", rec.order),
                        Style::default().fg(Color::Cyan),
                    ),
                    Span::styled(rec.cell_short.clone(), Style::default().fg(Color::White)),
                    Span::styled(
                        format!("  → {}", rec.status),
                        Style::default().fg(status_color),
                    ),
                ]));
            }
        } else {
            timeline_lines.push(Line::from(Span::styled(
                "No history yet — run a tick first.",
                Style::default().fg(Color::DarkGray),
            )));
        }

        // Mini-timeline: 10 most recent epochs
        timeline_lines.push(Line::from(""));
        timeline_lines.push(Line::from(Span::styled(
            "─── recent epochs ───",
            Style::default().fg(Color::DarkGray),
        )));
        for (idx, summary) in app.history.iter().take(10).enumerate() {
            let (bullet, style) = if idx == app.history_offset {
                (
                    "●",
                    Style::default()
                        .fg(Color::Yellow)
                        .add_modifier(Modifier::BOLD),
                )
            } else {
                ("○", Style::default().fg(Color::DarkGray))
            };
            timeline_lines.push(Line::from(Span::styled(
                format!("{} ep:{:04}", bullet, summary.epoch),
                style,
            )));
        }

        let timeline = Paragraph::new(timeline_lines).block(
            Block::default()
                .borders(Borders::ALL)
                .title(" EPOCH TIMELINE  ◄ ► to navigate ")
                .border_style(Style::default().fg(Color::DarkGray))
                .title_style(Style::default().fg(Color::Cyan)),
        );
        f.render_widget(timeline, body[1]);
    } else {
        match app.live_right {
            LiveRightPanel::TickLog => {
                let log_lines: Vec<Line> = app
                    .logs
                    .iter()
                    .take(40)
                    .map(|e| {
                        Line::from(vec![
                            Span::styled(
                                format!("ep:{:03} ", e.epoch),
                                Style::default().fg(Color::Yellow),
                            ),
                            Span::styled(e.cell_short.clone(), Style::default().fg(Color::Cyan)),
                            Span::styled(
                                format!(" → {}", e.status),
                                Style::default().fg(Color::DarkGray),
                            ),
                        ])
                    })
                    .collect();
                let log = Paragraph::new(log_lines).block(
                    Block::default()
                        .borders(Borders::ALL)
                        .title(" TICK LOG ")
                        .border_style(Style::default().fg(Color::DarkGray))
                        .title_style(Style::default().fg(Color::Cyan)),
                );
                f.render_widget(log, body[1]);
            }
            LiveRightPanel::ServerTicks => {
                let mut lines: Vec<Line> = vec![Line::from(Span::styled(
                    "tick_history (server)",
                    Style::default()
                        .fg(Color::Yellow)
                        .add_modifier(Modifier::BOLD),
                ))];
                lines.push(Line::from(""));
                if app.server_tick_lines.is_empty() {
                    lines.push(Line::from(Span::styled(
                        "No server epochs yet — run a tick.",
                        Style::default().fg(Color::DarkGray),
                    )));
                } else {
                    for s in app.server_tick_lines.iter().rev() {
                        lines.push(Line::from(Span::styled(
                            s.clone(),
                            Style::default().fg(Color::White),
                        )));
                    }
                }
                let blk = Paragraph::new(lines).block(
                    Block::default()
                        .borders(Borders::ALL)
                        .title(" SERVER TICK-HISTORY ")
                        .border_style(Style::default().fg(Color::DarkGray))
                        .title_style(Style::default().fg(Color::Cyan)),
                );
                f.render_widget(blk, body[1]);
            }
            LiveRightPanel::Mailbox => {
                let mut lines: Vec<Line> = vec![Line::from(Span::styled(
                    "mailbox snapshot (peek)",
                    Style::default()
                        .fg(Color::Yellow)
                        .add_modifier(Modifier::BOLD),
                ))];
                lines.push(Line::from(""));
                if app.mailbox_lines.is_empty() {
                    lines.push(Line::from(Span::styled(
                        "Press Tab twice or ↑↓ after Tab to refresh.",
                        Style::default().fg(Color::DarkGray),
                    )));
                } else {
                    for s in &app.mailbox_lines {
                        lines.push(Line::from(Span::styled(
                            s.clone(),
                            Style::default().fg(Color::White),
                        )));
                    }
                }
                let blk = Paragraph::new(lines).block(
                    Block::default()
                        .borders(Borders::ALL)
                        .title(" MAILBOX ")
                        .border_style(Style::default().fg(Color::DarkGray))
                        .title_style(Style::default().fg(Color::Cyan)),
                );
                f.render_widget(blk, body[1]);
            }
        }
    }

    // Footer
    let footer_text = if app.view_mode == ViewMode::History {
        "  [←][→] Navigate epochs   [Space] Back to Live   [↑↓] Select cell   [Q]/[Esc] Quit"
    } else {
        "  [T]/[Enter] Tick   [A] Auto   [+] / [-] Speed   [Tab] Cycle right panel   [↑↓] Cells   [Space] History   [Q]/[Esc] Quit"
    };
    let footer = Paragraph::new(footer_text)
        .style(Style::default().fg(Color::DarkGray))
        .block(
            Block::default()
                .borders(Borders::ALL)
                .border_style(Style::default().fg(Color::DarkGray)),
        );
    f.render_widget(footer, outer[2]);
}

// ── Main ──────────────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("error")),
        )
        .init();

    // Bootstrap in-process control plane (same as viz-3d)
    let conn = rusqlite::Connection::open(":memory:")?;
    state_store::schema::apply_schema(&conn)?;
    audit::schema::apply_schema(&conn)?;
    graph::schema::apply_schema(&conn)?;
    let conn = Arc::new(std::sync::Mutex::new(conn));

    let app_state = Arc::new(control_plane::state::AppState {
        runtime: Arc::new(runtime::engine::WasmtimeEngine::new()?),
        state_store: Arc::new(state_store::SqliteStateStore::new(Arc::clone(&conn))),
        module_store: Arc::new(runtime::module_store::InMemoryModuleStore::new()),
        cell_registry: Arc::new(state_store::SqliteCellRegistry::new(Arc::clone(&conn))),
        graph: Arc::new(graph::store::SqlitePetgraphStore::new(Arc::clone(&conn))?),
        messaging: Arc::new(messaging::mailbox::InProcessMessaging::new()),
        audit: Arc::new(audit::sqlite::SqliteAuditLog::new(Arc::clone(&conn))),
        policy_engine: Arc::new(policy::engine::DefaultPolicyEngine),
        epoch: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        tick_lock: Arc::new(tokio::sync::Mutex::new(())),
        snapshot_store: Arc::new(control_plane::snapshot_store::InMemorySnapshotStore::new()),
        tick_history: control_plane::tick_history::new_memory_tick_history(),
        scenario_store: Arc::new(control_plane::scenario_store::InMemoryScenarioStore::new()),
        invariant_store: Arc::new(control_plane::invariant_store::InMemoryInvariantStore::new()),
    });

    let cell_types = vec![
        topology::CellType {
            wasm: counter_wasm(),
            role: azulejos_core::graph::NodeRole::Worker,
        },
        topology::CellType {
            wasm: logger_wasm(),
            role: azulejos_core::graph::NodeRole::Gateway,
        },
    ];
    let info = topology::build_from_env(Arc::clone(&app_state), cell_types).await?;

    // Set up terminal
    enable_raw_mode()?;
    let mut stdout = std::io::stdout();
    execute!(stdout, EnterAlternateScreen, EnableMouseCapture)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let mut tui = TuiApp {
        app_state: Arc::clone(&app_state),
        nodes: vec![],
        logs: vec![LogEntry {
            epoch: 0,
            cell_short: "READY".to_string(),
            status: format!(
                "{} ({} nodes, {} edges)",
                info.description, info.node_count, info.edge_count
            ),
        }],
        history: vec![],
        view_mode: ViewMode::Live,
        live_right: LiveRightPanel::TickLog,
        server_tick_lines: vec![],
        mailbox_lines: vec![],
        history_offset: 0,
        epoch: 0,
        table_state: TableState::default(),
        auto_tick: false,
        tick_speed: 3,
        last_tick: None,
        ticking: false,
    };
    tui.refresh_nodes().await;

    let run_result = run_loop(&mut terminal, &mut tui).await;

    // Always restore terminal
    disable_raw_mode()?;
    execute!(
        terminal.backend_mut(),
        LeaveAlternateScreen,
        DisableMouseCapture
    )?;
    terminal.show_cursor()?;

    run_result?;

    println!();
    println!("AZULEJOS terminal visualizer exited.");
    Ok(())
}

async fn run_loop(
    terminal: &mut Terminal<CrosstermBackend<std::io::Stdout>>,
    tui: &mut TuiApp,
) -> Result<()> {
    loop {
        terminal.draw(|f| draw(f, tui))?;

        // Auto-tick timer
        if tui.auto_tick {
            let interval = Duration::from_millis(2200 / tui.tick_speed as u64);
            let due = tui
                .last_tick
                .map(|t| t.elapsed() >= interval)
                .unwrap_or(true);
            if due {
                tui.last_tick = Some(Instant::now());
                tui.do_tick().await;
                continue;
            }
        }

        // Poll for input with short timeout
        if event::poll(Duration::from_millis(100))? {
            if let Event::Key(KeyEvent { code, .. }) = event::read()? {
                match code {
                    KeyCode::Char('q') | KeyCode::Esc => break,
                    KeyCode::Char('t') | KeyCode::Enter => {
                        tui.do_tick().await;
                    }
                    KeyCode::Char('a') => {
                        tui.auto_tick = !tui.auto_tick;
                        tui.last_tick = None;
                    }
                    KeyCode::Char('+') | KeyCode::Char('=') => {
                        tui.tick_speed = (tui.tick_speed + 1).min(10);
                    }
                    KeyCode::Char('-') => {
                        tui.tick_speed = tui.tick_speed.saturating_sub(1).max(1);
                    }
                    KeyCode::Tab if tui.view_mode == ViewMode::Live => {
                        tui.live_right = match tui.live_right {
                            LiveRightPanel::TickLog => LiveRightPanel::ServerTicks,
                            LiveRightPanel::ServerTicks => LiveRightPanel::Mailbox,
                            LiveRightPanel::Mailbox => LiveRightPanel::TickLog,
                        };
                        if tui.live_right == LiveRightPanel::Mailbox {
                            tui.refresh_mailbox_for_selection().await;
                        }
                    }
                    // History mode toggle
                    KeyCode::Char(' ') | KeyCode::Char('v') => {
                        if tui.view_mode == ViewMode::History {
                            tui.view_mode = ViewMode::Live;
                        } else {
                            tui.view_mode = ViewMode::History;
                            tui.history_offset = 0;
                        }
                    }
                    // Navigate epochs
                    KeyCode::Left | KeyCode::Char('h') => {
                        if tui.view_mode == ViewMode::Live {
                            tui.view_mode = ViewMode::History;
                            tui.history_offset = 0;
                        }
                        if !tui.history.is_empty() {
                            tui.history_offset =
                                (tui.history_offset + 1).min(tui.history.len() - 1);
                        }
                    }
                    KeyCode::Right | KeyCode::Char('l') if tui.view_mode == ViewMode::History => {
                        if tui.history_offset == 0 {
                            tui.view_mode = ViewMode::Live;
                        } else {
                            tui.history_offset = tui.history_offset.saturating_sub(1);
                        }
                    }
                    KeyCode::Down => {
                        let i = tui
                            .table_state
                            .selected()
                            .map(|i| (i + 1).min(tui.nodes.len().saturating_sub(1)))
                            .unwrap_or(0);
                        tui.table_state.select(Some(i));
                        if tui.view_mode == ViewMode::Live
                            && tui.live_right == LiveRightPanel::Mailbox
                        {
                            tui.refresh_mailbox_for_selection().await;
                        }
                    }
                    KeyCode::Up => {
                        let i = tui
                            .table_state
                            .selected()
                            .map(|i| i.saturating_sub(1))
                            .unwrap_or(0);
                        tui.table_state.select(Some(i));
                        if tui.view_mode == ViewMode::Live
                            && tui.live_right == LiveRightPanel::Mailbox
                        {
                            tui.refresh_mailbox_for_selection().await;
                        }
                    }
                    _ => {}
                }
            }
        }

        // Refresh nodes when epoch has advanced (e.g. after a tick)
        if tui.epoch
            < tui
                .app_state
                .epoch
                .load(std::sync::atomic::Ordering::SeqCst)
        {
            tui.refresh_nodes().await;
        }
    }
    Ok(())
}
