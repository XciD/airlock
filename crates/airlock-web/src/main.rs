//! Airlock Web — HTTP bridge for mobile access.
//!
//! A thin HTTP server that exposes the Airlock daemon via HTTP/SSE,
//! allowing access to the React app from a mobile browser on the LAN.

mod artifacts;
mod events;
mod ipc;
mod rpc;

use std::sync::Arc;

use axum::Router;
use axum::http::Method;
use axum::routing::{get, post};
use tower_http::cors::{Any, CorsLayer};

use ipc::IpcClient;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();

    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(3100);

    let ipc_client = Arc::new(IpcClient::new());

    // CORS: allow any origin for LAN access
    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods([Method::GET, Method::POST, Method::OPTIONS])
        .allow_headers(Any);

    // Static files: serve the Vite build output
    let static_dir = std::env::var("STATIC_DIR").unwrap_or_else(|_| {
        // Default to the airlock-app dist directory relative to workspace root
        let manifest_dir = env!("CARGO_MANIFEST_DIR");
        format!("{}/../../crates/airlock-app/dist", manifest_dir)
    });

    let app = Router::new()
        .route("/api/rpc", post(rpc::handle_rpc))
        .route("/api/events", get(events::handle_events))
        .route("/api/artifacts/*path", get(artifacts::handle_artifact))
        .fallback_service(tower_http::services::ServeDir::new(&static_dir))
        .layer(cors)
        .with_state(ipc_client);

    let addr = format!("0.0.0.0:{}", port);
    let listener = tokio::net::TcpListener::bind(&addr).await?;

    // Print LAN access info
    if let Ok(interfaces) = local_ip_addresses() {
        tracing::info!("airlock-web listening on port {}", port);
        for ip in &interfaces {
            println!("  http://{}:{}/", ip, port);
        }
    } else {
        println!("  http://0.0.0.0:{}/", port);
    }

    axum::serve(listener, app).await?;
    Ok(())
}

/// Get local IP addresses for LAN access display.
fn local_ip_addresses() -> Result<Vec<String>, std::io::Error> {
    use std::net::UdpSocket;

    // Connect to a remote address to find the local IP (doesn't actually send data)
    let socket = UdpSocket::bind("0.0.0.0:0")?;
    socket.connect("8.8.8.8:80")?;
    let addr = socket.local_addr()?;
    Ok(vec![addr.ip().to_string()])
}
