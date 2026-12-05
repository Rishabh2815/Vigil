use std::sync::Arc;
use vigil::{http, Config, Engine};

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt().with_target(false).with_max_level(tracing::Level::INFO).init();

    let cfg = match Config::from_env() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("configuration error: {e}");
            std::process::exit(2);
        }
    };
    tracing::info!(shards = cfg.shards, addr = %cfg.addr, data_dir = %cfg.data_dir.display(), fsync = ?cfg.fsync, "starting vigil");

    let addr = cfg.addr.clone();
    let self_monitor = cfg.self_monitor;
    let t0 = std::time::Instant::now();
    let engine: Arc<Engine> = match Engine::open(cfg) {
        Ok(e) => e,
        Err(e) => {
            eprintln!("startup failed: {e}");
            std::process::exit(1);
        }
    };
    tracing::info!(
        replayed_points = engine.metrics.replayed_points.get(),
        series = engine.metrics.series.get(),
        recovery_ms = t0.elapsed().as_millis() as u64,
        "recovery complete"
    );

    let listener = match tokio::net::TcpListener::bind(&addr).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("cannot bind {addr}: {e}");
            engine.shutdown();
            std::process::exit(1);
        }
    };

    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let mon = if self_monitor { Some(tokio::spawn(http::self_monitor(engine.clone(), stop_rx))) } else { None };

    let shutdown = async {
        let ctrl_c = async {
            let _ = tokio::signal::ctrl_c().await;
        };
        #[cfg(unix)]
        let term = async {
            if let Ok(mut s) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                s.recv().await;
            }
        };
        #[cfg(not(unix))]
        let term = std::future::pending::<()>();
        tokio::select! { _ = ctrl_c => {}, _ = term => {} }
        tracing::info!("shutdown signal received; draining");
    };

    if let Err(e) = axum::serve(listener, http::router(engine.clone())).with_graceful_shutdown(shutdown).await {
        tracing::error!("server error: {e}");
    }
    let _ = stop_tx.send(true);
    if let Some(m) = mon {
        let _ = m.await;
    }
    engine.shutdown();
    tracing::info!("clean shutdown complete");
}
