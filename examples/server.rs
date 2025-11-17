use axum::{
    Router,
    extract::ws::{Message, WebSocket, WebSocketUpgrade},
    response::Response,
    routing::any,
};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() {
    // No tracing_subscriber — simple println logging only.
    let app = Router::new().route("/echo", any(ws_handler));

    let addr = "127.0.0.1:3000";
    let listener = TcpListener::bind(addr).await.unwrap();
    println!("Server listening on http://{addr} (HTTP/1.1 + HTTP/2)");

    axum::serve(listener, app).await.unwrap();
}

// Handle WebSocket upgrade (HTTP/1.1 GET Upgrade or HTTP/2 CONNECT :protocol=websocket)
async fn ws_handler(ws: WebSocketUpgrade) -> Response {
    ws.on_upgrade(handle_socket)
}

// Actual WebSocket logic
async fn handle_socket(mut socket: WebSocket) {
    println!("[server] new WebSocket connection");

    // Send initial greeting
    if socket
        .send(Message::Text("server: hello client".into()))
        .await
        .is_err()
    {
        println!("[server] client disconnected while sending initial message");
        return;
    }

    // Echo loop
    while let Some(Ok(msg)) = socket.recv().await {
        match msg {
            Message::Text(text) => {
                println!("[server] recv text: {text}");

                let reply = Message::Text(format!("echo: {text}").into());
                if socket.send(reply).await.is_err() {
                    println!("[server] client disconnected while sending echo");
                    break;
                }
            }
            Message::Binary(bin) => {
                println!("[server] recv {} bytes binary", bin.len());

                if socket.send(Message::Binary(bin)).await.is_err() {
                    println!("[server] client disconnected while sending binary echo");
                    break;
                }
            }
            Message::Ping(_) | Message::Pong(_) => {
                // Auto-handled by tungstenite
            }
            Message::Close(frame) => {
                println!("[server] received close frame: {:?}", frame);
                break;
            }
        }
    }

    println!("[server] websocket closed");
}
