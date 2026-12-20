use std::sync::Arc;
use tracing::info;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    info!("starting azulejos control plane");

    let db_path = std::env::var("AZULEJOS_DB").unwrap_or_else(|_| "azulejos.db".to_string());
    let conn = rusqlite::Connection::open(&db_path)?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    conn.pragma_update(None, "foreign_keys", "ON")?;
    conn.busy_timeout(std::time::Duration::from_secs(5))?;
    state_store::schema::apply_schema(&conn)?;
    audit::schema::apply_schema(&conn)?;
    graph::schema::apply_schema(&conn)?;
    info!(db_path = %db_path, "database opened and schema applied");
    let conn = Arc::new(std::sync::Mutex::new(conn));

    let state = Arc::new(control_plane::state::AppState {
        runtime: Arc::new(runtime::engine::WasmtimeEngine::new()?),
        state_store: Arc::new(state_store::SqliteStateStore::new(Arc::clone(&conn))),
        module_store: Arc::new(runtime::module_store::SqliteModuleStore::new(Arc::clone(
            &conn,
        ))?),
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

    let auth_token = std::env::var("AZULEJOS_AUTH_TOKEN")
        .map_err(|_| anyhow::anyhow!("AZULEJOS_AUTH_TOKEN must be set"))?;
    if auth_token.trim().is_empty() {
        anyhow::bail!("AZULEJOS_AUTH_TOKEN must not be empty or whitespace");
    }

    let app = control_plane::router::build_with_auth(
        state,
        control_plane::router::MutationAuthConfig {
            bearer_token: Some(auth_token),
        },
    );
    let addr = std::env::var("AZULEJOS_ADDR").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    if let Ok(sock) = addr.parse::<std::net::SocketAddr>() {
        if !sock.ip().is_loopback() {
            tracing::warn!(
                addr = %addr,
                "binding control plane to a non-loopback address over plaintext HTTP; GET routes are unauthenticated — place behind a TLS-terminating reverse proxy"
            );
        }
    }
    info!("listening on {}", addr);

    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;
    Ok(())
}
