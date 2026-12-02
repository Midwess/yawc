//! WebSockets on a caller-owned `tokio-uring` runtime.
//!
//! Each connection stays on the thread whose runtime drives it. The application
//! owns the listener, worker threads, runtime configuration, and deadlines.

mod framed;

use std::{
    future::poll_fn,
    io,
    net::Shutdown,
    str::FromStr,
    task::{Context, Poll},
};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use bytes::{Buf, BytesMut};
use hyper::{header, HeaderMap, Method, Request, Response, Version};
use tokio_uring::{buf::BoundedBuf, net::TcpStream};
use url::Url;

use crate::{
    compression::WebSocketExtensions, streaming::Streaming, Frame, Negotiation, Options, Result,
    Role, WebSocket, WebSocketError,
};

use super::{connection_lists_upgrade, http1_request, verify, HttpRequestBuilder, HttpStream};

#[doc(hidden)]
pub use framed::UringFramed;

const MAX_HEAD_BYTES: usize = 16 * 1024;
const MAX_HEADERS: usize = 64;
const INITIAL_HEAD_CAPACITY: usize = 1024;

/// A WebSocket that uses the current thread's io_uring driver.
pub type UringWebSocket = WebSocket<TcpStream, UringFramed>;

impl UringWebSocket {
    /// Reads the next message that can be assembled from buffered bytes.
    ///
    /// Returns `None` when the available bytes cannot produce another message.
    /// Use this after [`Self::next_frame`] to drain a batch before flushing replies.
    /// This operation can wait for writes required by the WebSocket protocol.
    pub async fn next_buffered_frame(&mut self) -> Result<Option<Frame>> {
        poll_fn(|cx| self.poll_next_buffered_frame(cx)).await
    }

    /// Polls for a buffered message without submitting or polling a socket read.
    pub fn poll_next_buffered_frame(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<Frame>>> {
        self.poll_message(cx, Streaming::poll_buffered_frame_with_limit)
    }
}

/// Accepts a plain HTTP/1.1 WebSocket upgrade on a dedicated WebSocket connection.
///
/// Call this inside the `tokio-uring` runtime that owns `socket`. The application
/// supplies any handshake deadline. Applications that handle HTTP routing and
/// upgrade elsewhere can pass the resulting stream to [`from_stream`].
pub async fn accept(socket: TcpStream, options: Options) -> Result<UringWebSocket> {
    let socket = HandshakeSocket(Some(socket));
    socket.stream().set_nodelay(options.no_delay)?;
    let (mut buffer, head_len) = read_head(socket.stream(), BytesMut::new()).await?;
    let request = parse_request(&buffer[..head_len])?;
    validate_request(&request)?;
    let (response, negotiated) = WebSocket::<HttpStream>::upgrade_response(&request, &options)?;

    let mut reply = Vec::with_capacity(256);
    reply.extend_from_slice(b"HTTP/1.1 101 Switching Protocols\r\n");
    encode_headers(&mut reply, response.headers());
    socket.stream().write_all(reply).await.0?;
    buffer.advance(head_len);

    Ok(websocket(
        socket.into_stream(),
        Role::Server,
        buffer,
        &negotiated,
    ))
}

/// Performs a plain `ws://` handshake over an already connected ring socket.
///
/// Connect the socket and call this function inside the same `tokio-uring`
/// runtime. The URL supplies the request target and Host header.
pub async fn handshake(
    mut url: Url,
    socket: TcpStream,
    options: Options,
) -> Result<UringWebSocket> {
    if url.scheme() != "ws" || url.host().is_none() {
        return Err(WebSocketError::InvalidHttpScheme);
    }
    let socket = HandshakeSocket(Some(socket));
    url.set_fragment(None);
    socket.stream().set_nodelay(options.no_delay)?;
    let (request, key) = http1_request(&url, &options, HttpRequestBuilder::new());
    let mut head = Vec::with_capacity(256);
    head.extend_from_slice(b"GET ");
    head.extend_from_slice(
        request
            .uri()
            .path_and_query()
            .expect("request target")
            .as_str()
            .as_bytes(),
    );
    head.extend_from_slice(b" HTTP/1.1\r\n");
    encode_headers(&mut head, request.headers());
    socket.stream().write_all(head).await.0?;

    let mut buffer = BytesMut::new();
    for _ in 0..16 {
        let (mut received, head_len) = read_head(socket.stream(), buffer).await?;
        let response = parse_response(&received[..head_len])?;
        received.advance(head_len);
        if response.status().is_informational()
            && response.status() != hyper::StatusCode::SWITCHING_PROTOCOLS
        {
            buffer = received;
            continue;
        }
        let negotiated = verify(&response, &key, options)?;
        return Ok(websocket(
            socket.into_stream(),
            Role::Client,
            received,
            &negotiated,
        ));
    }
    Err(invalid_head("too many informational HTTP responses").into())
}

/// Wraps a ring socket after the application completes the WebSocket upgrade.
///
/// `read_buffer` contains any frame bytes already read from the socket.
/// `extensions` is the negotiated `Sec-WebSocket-Extensions` header, if present.
pub fn from_stream(
    socket: TcpStream,
    role: Role,
    read_buffer: BytesMut,
    extensions: Option<&str>,
    options: Options,
) -> Result<UringWebSocket> {
    let extensions = extensions
        .map(WebSocketExtensions::from_str)
        .and_then(std::result::Result::ok);
    let negotiated = Negotiation::new(extensions, &options, role)?;
    Ok(websocket(socket, role, read_buffer, &negotiated))
}

fn websocket(
    socket: TcpStream,
    role: Role,
    read_buffer: BytesMut,
    negotiated: &Negotiation,
) -> UringWebSocket {
    let framed = UringFramed::new(socket, role, read_buffer, negotiated);
    WebSocket::with_streaming(Streaming::with_transport(framed, negotiated), negotiated)
}

struct HandshakeSocket(Option<TcpStream>);

impl HandshakeSocket {
    fn stream(&self) -> &TcpStream {
        self.0.as_ref().expect("handshake socket")
    }

    fn into_stream(mut self) -> TcpStream {
        self.0.take().expect("handshake socket")
    }
}

impl Drop for HandshakeSocket {
    fn drop(&mut self) {
        if let Some(socket) = &self.0 {
            let _ = socket.shutdown(Shutdown::Both);
        }
    }
}

async fn read_head(socket: &TcpStream, mut buffer: BytesMut) -> io::Result<(BytesMut, usize)> {
    let mut searched = 0;
    loop {
        if let Some(end) = buffer[searched..]
            .windows(4)
            .position(|bytes| bytes == b"\r\n\r\n")
        {
            return Ok((buffer, searched + end + 4));
        }

        let len = buffer.len();
        if len == MAX_HEAD_BYTES {
            return Err(invalid_head("HTTP handshake headers exceed 16 KiB"));
        }

        searched = len.saturating_sub(3);
        buffer.reserve(INITIAL_HEAD_CAPACITY.saturating_sub(len).max(1));
        let end = buffer.capacity().min(MAX_HEAD_BYTES);
        let (result, slice) = socket.read(buffer.slice(len..end)).await;
        if result? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        buffer = slice.into_inner();
    }
}

fn parse_request(bytes: &[u8]) -> io::Result<Request<()>> {
    let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
    let mut parsed = httparse::Request::new(&mut headers);
    if parsed.parse(bytes).ok() != Some(httparse::Status::Complete(bytes.len()))
        || parsed.version != Some(1)
    {
        return Err(invalid_head("expected an HTTP/1.1 request"));
    }
    let mut request = Request::builder()
        .method(parsed.method.unwrap_or_default())
        .uri(parsed.path.unwrap_or_default())
        .version(Version::HTTP_11)
        .body(())
        .map_err(|_| invalid_head("invalid WebSocket request target"))?;
    copy_headers(request.headers_mut(), parsed.headers)?;
    Ok(request)
}

fn parse_response(bytes: &[u8]) -> io::Result<Response<()>> {
    let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
    let mut parsed = httparse::Response::new(&mut headers);
    if parsed.parse(bytes).ok() != Some(httparse::Status::Complete(bytes.len()))
        || parsed.version != Some(1)
    {
        return Err(invalid_head("expected an HTTP/1.1 response"));
    }
    let mut response = Response::builder()
        .status(parsed.code.unwrap_or_default())
        .version(Version::HTTP_11)
        .body(())
        .map_err(|_| invalid_head("invalid WebSocket response status"))?;
    copy_headers(response.headers_mut(), parsed.headers)?;
    Ok(response)
}

fn copy_headers(target: &mut HeaderMap, headers: &[httparse::Header<'_>]) -> io::Result<()> {
    for header in headers {
        let name = header::HeaderName::from_bytes(header.name.as_bytes())
            .map_err(|_| invalid_head("invalid HTTP handshake header name"))?;
        let value = header::HeaderValue::from_bytes(header.value)
            .map_err(|_| invalid_head("invalid HTTP handshake header value"))?;
        target.append(name, value);
    }
    Ok(())
}

fn encode_headers(output: &mut Vec<u8>, headers: &HeaderMap) {
    for (name, value) in headers {
        output.extend_from_slice(name.as_str().as_bytes());
        output.extend_from_slice(b": ");
        output.extend_from_slice(value.as_bytes());
        output.extend_from_slice(b"\r\n");
    }
    output.extend_from_slice(b"\r\n");
}

fn validate_request(request: &Request<()>) -> Result<()> {
    let headers = request.headers();
    if request.method() != Method::GET
        || headers.get_all(header::HOST).iter().count() != 1
        || headers.contains_key(header::TRANSFER_ENCODING)
        || headers
            .get_all(header::CONTENT_LENGTH)
            .iter()
            .any(|value| value.as_bytes() != b"0")
    {
        return Err(invalid_head("invalid HTTP/1.1 WebSocket upgrade request").into());
    }
    if !connection_lists_upgrade(headers) {
        return Err(WebSocketError::InvalidConnectionHeader);
    }
    if !headers
        .get(header::UPGRADE)
        .is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"websocket"))
    {
        return Err(WebSocketError::InvalidUpgradeHeader);
    }
    let mut keys = headers.get_all(header::SEC_WEBSOCKET_KEY).iter();
    let key = keys.next().ok_or(WebSocketError::MissingSecWebSocketKey)?;
    let mut decoded = [0; 18];
    if keys.next().is_some() || STANDARD.decode_slice(key.as_bytes(), &mut decoded).ok() != Some(16)
    {
        return Err(invalid_head("invalid Sec-WebSocket-Key").into());
    }
    Ok(())
}

fn invalid_head(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
