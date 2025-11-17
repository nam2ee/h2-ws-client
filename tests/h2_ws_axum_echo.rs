use std::net::SocketAddr;

use axum::{
    extract::ws::{Message, WebSocket, WebSocketUpgrade},
    response::Response,
    routing::any,
    Router,
};
use futures_util::{SinkExt, StreamExt};
use h2_ws_client::{H2WebSocketStream, H2WsConnection};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

/// Start an axum server that accepts WebSocket connections on `/echo`
/// over HTTP/1.1 or HTTP/2 (extended CONNECT).
async fn spawn_axum_echo_server() -> SocketAddr {
    // Simple echo WebSocket handler
    async fn handle_socket(mut socket: WebSocket) {
        while let Some(Ok(msg)) = socket.recv().await {
            match msg {
                Message::Text(text) => {
                    // Echo back the same text
                    if socket.send(Message::Text(text)).await.is_err() {
                        break;
                    }
                }
                Message::Binary(bin) => {
                    if socket.send(Message::Binary(bin)).await.is_err() {
                        break;
                    }
                }
                Message::Ping(_) | Message::Pong(_) => {
                    // Tungstenite handles ping/pong automatically.
                }
                Message::Close(_) => {
                    break;
                }
            }
        }
    }

    async fn ws_handler(ws: WebSocketUpgrade) -> Response {
        ws.on_upgrade(handle_socket)
    }

    let app = Router::new().route("/echo", any(ws_handler));

    // Bind on an ephemeral port so tests can run in parallel
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    // Spawn the server in the background
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    addr
}

#[tokio::test]
async fn http2_websocket_echo_roundtrip() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize tracing for debugging during tests.
    let _ = tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "h2_ws_client=debug,axum=info,hyper=info".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .try_init();

    // Start the axum echo server.
    let addr = spawn_axum_echo_server().await;
    let addr_str = format!("{}", addr);

    // Connect the HTTP/2 WebSocket client over TCP.
    let mut conn = H2WsConnection::connect_tcp(&addr_str).await?;

    // Open a WebSocket on /echo. We don't care about subprotocol here.
    let mut ws: H2WebSocketStream = conn
        .connect_websocket("/echo", "localhost", None)
        .await?;

    // Send a text message.
    let msg = tungstenite::Message::Text("hello test".into());
    ws.send(msg.clone()).await?;

    // Receive the echo.
    if let Some(Ok(reply)) = ws.next().await {
        assert_eq!(reply, msg);
    } else {
        panic!("connection closed without reply");
    }

    ws.close(None).await?;

    Ok(())
}
