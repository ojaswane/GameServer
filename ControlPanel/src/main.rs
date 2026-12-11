// HTTP Request (from the browser) ----> Go to the middleware ----> Go to the Home Server ----> We will send the request to the queue (if queue is not full) ----> Game agent (websockets) will pick up the request and process it ----> Game agent will send the response back to the Home Server ----> Home Server will send the response back to the middleware ----> Middleware will send the response back to the browser

use axum::{
    Json, Router,
    routing::{get, post},
};
use serde::Serialize;
use std::time::Duration;
use std::{collections::HashMap, net::SocketAddr, sync::Arc};
use tokio::sync::RwLock;
use tower_http::trace::TraceLayer;
use tracing_subscriber::EnvFilter;
use workers::WorkerRegistry;
mod dispatch;
mod session;
mod signaling;
mod workers;

#[derive(Serialize)]
struct HealthCheckResponse {
    status: String,
}

// when client sents the Request , to check the json response
async fn health_check() -> Json<HealthCheckResponse> {
    let response = HealthCheckResponse {
        status: "OK".to_string(),
    };
    Json(response)
}

// monitor the heartbeat of the game agent
pub async fn monitor_workers(registry: WorkerRegistry) {
    let mut interval = tokio::time::interval(Duration::from_secs(5));

    loop {
        interval.tick().await;

        let mut workers = registry.write().await;

        // Remove workers after 30 seconds without a heartbeat so they can register again.
        workers::remove_stale_workers(&mut workers, Duration::from_secs(30));
    }
}

#[tokio::main]
async fn main() {
    let log_filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,tower_http=info"));
    tracing_subscriber::fmt().with_env_filter(log_filter).init();

    // Create one shared worker registry.
    let worker_registry: workers::WorkerRegistry = Arc::new(RwLock::new(HashMap::new()));
    let session_registry: session::SessionRegistry = Arc::new(RwLock::new(HashMap::new()));
    let dispatch_state = dispatch::WorkerDispatchState::new(
        Arc::clone(&worker_registry),
        Arc::clone(&session_registry),
    );
    let signaling_state =
        signaling::SignalingState::new(Arc::clone(&worker_registry), Arc::clone(&session_registry));

    let monitor_registry = Arc::clone(&worker_registry);

    tokio::spawn(async move {
        tracing::info!("worker heartbeat monitor started");
        monitor_workers(monitor_registry).await;
    });

    // Check the json response
    let worker_routes = Router::new()
        .route("/health", get(health_check))
        .route(
            "/workers",
            get(workers::list_workers).post(workers::register_worker),
        )
        .route(
            "/workers/register",
            axum::routing::post(workers::register_worker),
        )
        .route(
            "/workers/{worker_id}/heartbeat",
            axum::routing::post(workers::heartbeat),
        )
        .with_state(Arc::clone(&worker_registry));

    let session_routes = Router::new()
        .route("/sessions", post(session::create_client_session))
        .with_state((Arc::clone(&session_registry), dispatch_state.clone()));

    let worker_control_routes = Router::new()
        .route(
            "/ws/workers/{worker_id}",
            get(dispatch::worker_control_socket),
        )
        .with_state(dispatch_state);

    let connection_info_routes = Router::new()
        .route(
            "/sessions/{session_id}/connection-info",
            get(workers::session_connection_info),
        )
        .with_state((Arc::clone(&worker_registry), Arc::clone(&session_registry)));

    let signaling_routes = Router::new()
        .route(
            "/ws/workers/{worker_id}/sessions/{session_id}",
            get(signaling::worker_socket),
        )
        .route("/ws/sessions/{session_id}", get(signaling::client_socket))
        .with_state(signaling_state);

    let setup_routes = Router::new()
        .route("/workers/{worker_id}/game-setup", post(workers::game_setup))
        .with_state((worker_registry, session_registry));

    let app = worker_routes
        .merge(session_routes)
        .merge(worker_control_routes)
        .merge(connection_info_routes)
        .merge(signaling_routes)
        .merge(setup_routes)
        .layer(TraceLayer::new_for_http());

    let address = SocketAddr::from(([0, 0, 0, 0], 8080));

    let listener = match tokio::net::TcpListener::bind(address).await {
        Ok(listener) => listener,
        Err(error) => {
            tracing::error!(%address, %error, "failed to bind Control Panel listener");
            return;
        }
    };
    tracing::info!(%address, "Control Panel listening");

    if let Err(error) = axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .await
    {
        tracing::error!(%error, "Control Panel server stopped with an error");
    }
}
