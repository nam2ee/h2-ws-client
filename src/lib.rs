//! Minimal client-side WebSocket over HTTP/2 on top of hyper and tokio-tungstenite.
//!
//! This crate provides a small abstraction that:
//! - Establishes an HTTP/2 connection over an arbitrary I/O (TCP for now)
//! - Issues an RFC 8441 extended CONNECT request with `:protocol = "websocket"`
//! - Returns a `tokio_tungstenite::WebSocketStream` you can use as a normal WebSocket.

use std::fmt;

use bytes::Bytes;
use http::{Method, Request, header};
use http_body_util::Empty;
use hyper::client::conn::http2;
use hyper::ext::Protocol;
use hyper_util::rt::{TokioExecutor, TokioIo};
use thiserror::Error;
use tokio::net::TcpStream;
use tokio_tungstenite::{WebSocketStream, tungstenite::protocol::Role};
use tracing::error;

/// Body type used for HTTP/2 CONNECT requests.
///
/// We do not send a request body for WebSocket CONNECT, so this is always empty.
type Body = Empty<Bytes>;

/// Type alias for the WebSocket stream used by this crate.
///
/// The inner I/O is a hyper `Upgraded` stream wrapped in `TokioIo`,
/// which implements `AsyncRead + AsyncWrite`.
pub type H2WebSocketStream = WebSocketStream<TokioIo<hyper::upgrade::Upgraded>>;

/// Errors that can occur when establishing or using an HTTP/2 WebSocket connection.
#[derive(Debug, Error)]
pub enum H2WsError {
    /// I/O error while creating the underlying TCP connection.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// Error returned from hyper (handshake, request send, upgrade, etc.).
    #[error("hyper error: {0}")]
    Hyper(#[from] hyper::Error),

    /// The server responded with a non-success HTTP status code.
    #[error("unexpected HTTP status: {0}")]
    Status(hyper::StatusCode),
}

// ⚠️ This impl is NOT needed and conflicts with the standard library's blanket impl:
// impl<E: Error + Send + Sync + 'static> From<E> for Box<dyn Error + Send + Sync>.
// So we REMOVE it.
// impl From<H2WsError> for Box<dyn std::error::Error + Send + Sync> { ... }

/// An HTTP/2 connection that can open WebSocket streams via extended CONNECT.
///
/// Internally this wraps hyper's HTTP/2 client connection and keeps the
/// `SendRequest` handle alive. The HTTP/2 connection driver is spawned on a
/// background task.
pub struct H2WsConnection {
    send_request: http2::SendRequest<Body>,
}

impl fmt::Debug for H2WsConnection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("H2WsConnection").finish()
    }
}

impl H2WsConnection {
    /// Establish a new HTTP/2 client connection over plain TCP (h2c).
    ///
    /// This helper is TCP-specific. If you need TLS, you can add a method like
    /// `connect_tls` that wraps a TLS stream and passes it into `Self::from_io`.
    pub async fn connect_tcp(addr: &str) -> Result<Self, H2WsError> {
        // Connect the underlying TCP socket.
        let tcp = TcpStream::connect(addr).await?;
        let io = TokioIo::new(tcp);

        // Perform the HTTP/2 handshake. This sets up the H2 state machine and
        // returns:
        // - a `SendRequest` handle for creating new streams
        // - a connection future that drives the H2 state forward
        let (send_request, conn) = http2::Builder::new(TokioExecutor::new())
            .handshake(io)
            .await?;

        // Spawn the H2 connection driver on a background task. It is responsible
        // for reading/writing frames, handling flow control, etc.
        tokio::spawn(async move {
            if let Err(e) = conn.await {
                error!("h2 connection error: {e}");
            }
        });

        Ok(Self { send_request })
    }

    /// Create an `H2WsConnection` from an arbitrary I/O stream.
    ///
    /// The `io` type must implement `AsyncRead + AsyncWrite + Unpin + Send + 'static`.
    /// This allows integrating with custom transports (TLS, Unix sockets, etc).
    pub async fn from_io<I>(io: I) -> Result<Self, H2WsError>
    where
        I: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        let io = TokioIo::new(io);

        let (send_request, conn) = http2::Builder::new(TokioExecutor::new())
            .handshake(io)
            .await?;

        tokio::spawn(async move {
            if let Err(e) = conn.await {
                error!("h2 connection error: {e}");
            }
        });

        Ok(Self { send_request })
    }

    /// Open a WebSocket over this HTTP/2 connection using RFC 8441 extended CONNECT.
    ///
    /// - `path`: HTTP request path, e.g. `"/echo"`.
    /// - `host`: value for the `Host` header, e.g. `"localhost"`.
    /// - `subprotocol`: optional WebSocket subprotocol, e.g. `"echo"` or `"graphql-ws"`.
    ///
    /// This method:
    /// 1. Sends a `CONNECT` request with `:protocol = "websocket"`.
    /// 2. Checks that the status code is 2xx.
    /// 3. Calls `hyper::upgrade::on` to obtain the upgraded I/O stream.
    /// 4. Wraps the upgraded stream in `tokio_tungstenite::WebSocketStream`.
    pub async fn connect_websocket(
        &mut self,
        path: &str,
        host: &str,
        subprotocol: Option<&str>,
    ) -> Result<H2WebSocketStream, H2WsError> {
        // Build the CONNECT request with :protocol = "websocket".
        let mut builder = Request::builder()
            .method(Method::CONNECT)
            .uri(path)
            .extension(Protocol::from_static("websocket"))
            .header("sec-websocket-version", "13")
            .header(header::HOST, host);

        if let Some(proto) = subprotocol {
            builder = builder.header("sec-websocket-protocol", proto);
        }

        let req: Request<Body> = builder
            .body(Empty::new())
            .expect("request builder never fails");

        // Send the request on a new HTTP/2 stream.
        let mut response = self.send_request.send_request(req).await?;

        // For WebSocket over CONNECT, the server should respond with a 2xx status code.
        if !response.status().is_success() {
            // Optionally collect the body for debugging. This is skipped for performance
            // reasons, but you can uncomment if you want more details.
            /*
            let body_bytes = response
                .into_body()
                .collect()
                .await
                .map_err(H2WsError::Hyper)?
                .to_bytes();
            tracing::error!(
                "WebSocket CONNECT failed: {} {}",
                response.status(),
                String::from_utf8_lossy(&body_bytes),
            );
            */
            return Err(H2WsError::Status(response.status()));
        }

        // Upgrade this HTTP/2 stream into a raw I/O stream. For HTTP/2, this
        // represents the DATA frame payloads of this CONNECT stream, abstracted
        // as a bidirectional byte stream.
        let upgraded = hyper::upgrade::on(&mut response).await?;
        let upgraded = TokioIo::new(upgraded);

        // Wrap the upgraded I/O in a WebSocketStream. From this point on we can
        // use it like a normal WebSocket (send/recv messages).
        let ws = WebSocketStream::from_raw_socket(upgraded, Role::Client, None).await;

        Ok(ws)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_display_is_reasonable() {
        let status = hyper::StatusCode::BAD_REQUEST;
        let err = H2WsError::Status(status);
        let s = format!("{err}");
        assert!(s.contains("unexpected HTTP status"));
        assert!(s.contains("400"));
    }
}
