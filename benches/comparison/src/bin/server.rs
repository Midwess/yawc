use std::{
    env,
    future::poll_fn,
    net::SocketAddr,
    task::{Context, Poll},
};

use anyhow::{bail, ensure, Result};
use bytes::Bytes;
use fastwebsockets::{Frame as FastFrame, Payload as FastPayload};
use futures::{FutureExt, SinkExt, StreamExt};
use http_body_util::Empty;
use hyper::{body::Incoming, server::conn::http1, service::service_fn, Request, Response};
use hyper_util::rt::TokioIo;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpListener, UnixListener},
};
use tokio_tungstenite::tungstenite::Message;
use yawc::{streaming::FrameTransport, Frame, OpCode, Options, WebSocket};

#[path = "server/telemetry.rs"]
mod telemetry;
use telemetry::TelemetryState;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Workload {
    Echo,
    Telemetry,
}

#[derive(Clone, Copy)]
enum Library {
    Yawc,
    YawcBatched,
    YawcBuffered(usize),
    Fastwebsockets,
    Tungstenite,
    TungsteniteBatched,
}

fn yawc_reply(frame: Frame, workload: Workload, state: &mut TelemetryState) -> Result<Frame> {
    if workload == Workload::Echo {
        return Ok(frame);
    }
    ensure!(
        frame.opcode() == OpCode::Binary,
        "telemetry requires binary frames"
    );
    Ok(Frame::binary(state.acknowledge_buffered(frame.payload())?))
}

fn yawc_options(library: Library) -> Options {
    let options = Options::default()
        .with_utf8()
        .without_compression()
        .with_no_delay();
    if let Library::YawcBuffered(capacity) = library {
        return options
            .with_read_buffer_capacity(capacity)
            .with_backpressure_boundary(64 * 1024);
    }
    options
}

async fn yawc_connection<S, F: FrameTransport>(
    mut ws: WebSocket<S, F>,
    library: Library,
    workload: Workload,
    next_buffered: impl Fn(&mut WebSocket<S, F>, &mut Context<'_>) -> Poll<yawc::Result<Option<Frame>>>,
) -> Result<()> {
    let mut state = TelemetryState::default();
    if matches!(library, Library::YawcBatched | Library::YawcBuffered(_)) {
        loop {
            let mut frame = ws.next_frame().await?;
            for index in 0..32 {
                match frame.opcode() {
                    OpCode::Text | OpCode::Binary => {
                        ws.feed(yawc_reply(frame, workload, &mut state)?).await?
                    }
                    OpCode::Close => {
                        ws.close().await?;
                        return Ok(());
                    }
                    _ => {}
                }
                if index == 31 {
                    break;
                }
                match poll_fn(|cx| next_buffered(&mut ws, cx)).await? {
                    Some(next) => frame = next,
                    None => break,
                }
            }
            ws.flush().await?;
        }
    }
    loop {
        let frame = ws.next_frame().await?;
        match frame.opcode() {
            OpCode::Text | OpCode::Binary => {
                ws.send(yawc_reply(frame, workload, &mut state)?).await?
            }
            OpCode::Close => return Ok(()),
            _ => {}
        }
    }
}

fn poll_immediate_frame<S, F: FrameTransport>(
    ws: &mut WebSocket<S, F>,
    _: &mut Context<'_>,
) -> Poll<yawc::Result<Option<Frame>>> {
    Poll::Ready(ws.next_frame().now_or_never().transpose())
}

async fn upgrade(
    mut req: Request<Incoming>,
    library: Library,
    workload: Workload,
) -> Result<Response<Empty<Bytes>>> {
    match library {
        Library::Yawc | Library::YawcBatched | Library::YawcBuffered(_) => {
            let (response, future) =
                WebSocket::upgrade_with_options(&mut req, yawc_options(library))?;
            tokio::spawn(async move {
                yawc_connection(future.await?, library, workload, poll_immediate_frame).await
            });
            Ok(response)
        }
        Library::Fastwebsockets => {
            let (response, future) = fastwebsockets::upgrade::upgrade(&mut req)?;
            tokio::spawn(async move {
                let mut ws = fastwebsockets::FragmentCollector::new(future.await?);
                let mut state = TelemetryState::default();
                loop {
                    let frame = ws.read_frame().await?;
                    match frame.opcode {
                        fastwebsockets::OpCode::Text | fastwebsockets::OpCode::Binary => {
                            if workload == Workload::Telemetry {
                                ensure!(
                                    frame.opcode == fastwebsockets::OpCode::Binary,
                                    "telemetry requires binary frames"
                                );
                                let reply = state.acknowledge(&frame.payload)?;
                                ws.write_frame(FastFrame::binary(FastPayload::Owned(
                                    reply.to_vec(),
                                )))
                                .await?;
                            } else {
                                ws.write_frame(frame).await?;
                            }
                        }
                        fastwebsockets::OpCode::Close => break,
                        _ => {}
                    }
                }
                Ok::<_, anyhow::Error>(())
            });
            Ok(response)
        }
        Library::Tungstenite | Library::TungsteniteBatched => {
            unreachable!("tungstenite handles its own upgrade")
        }
    }
}

async fn connection<S: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
    stream: S,
    library: Library,
    workload: Workload,
) -> Result<()> {
    if matches!(library, Library::Tungstenite | Library::TungsteniteBatched) {
        let mut ws = tokio_tungstenite::accept_async(stream).await?;
        let mut state = TelemetryState::default();
        while let Some(message) = ws.next().await {
            let mut message = message?;
            if matches!(library, Library::TungsteniteBatched) {
                for index in 0..32 {
                    if message.is_close() {
                        ws.flush().await?;
                        return Ok(());
                    }
                    if message.is_text() || message.is_binary() {
                        let reply = if workload == Workload::Telemetry {
                            ensure!(message.is_binary(), "telemetry requires binary messages");
                            Message::binary(state.acknowledge(&message.into_data())?.to_vec())
                        } else {
                            message
                        };
                        ws.feed(reply).await?;
                    }
                    if index == 31 {
                        break;
                    }
                    match ws.next().now_or_never() {
                        Some(Some(next)) => message = next?,
                        Some(None) => return Ok(()),
                        None => break,
                    }
                }
                ws.flush().await?;
                continue;
            }
            if message.is_close() {
                break;
            }
            if message.is_text() || message.is_binary() {
                let reply = if workload == Workload::Telemetry {
                    ensure!(message.is_binary(), "telemetry requires binary messages");
                    Message::binary(state.acknowledge(&message.into_data())?.to_vec())
                } else {
                    message
                };
                ws.send(reply).await?;
            }
        }
    } else {
        http1::Builder::new()
            .serve_connection(
                TokioIo::new(stream),
                service_fn(move |req| upgrade(req, library, workload)),
            )
            .with_upgrades()
            .await?;
    }
    Ok(())
}

fn main() -> Result<()> {
    let mut args = env::args().skip(1);
    let name = args.next();
    let library = match name.as_deref() {
        Some("yawc" | "yawc-uring") => Library::Yawc,
        Some("yawc-batched" | "yawc-uring-batched") => Library::YawcBatched,
        Some("yawc-buffered-32k" | "yawc-uring-buffered-32k" | "yawc-uring-drain-32k") => {
            Library::YawcBuffered(32 * 1024)
        }
        Some("yawc-buffered") => Library::YawcBuffered(64 * 1024),
        Some("yawc-buffered-128k" | "yawc-uring-buffered-128k") => {
            Library::YawcBuffered(128 * 1024)
        }
        Some("yawc-buffered-512k") => Library::YawcBuffered(512 * 1024),
        Some("fastwebsockets") => Library::Fastwebsockets,
        Some("tokio-tungstenite") => Library::Tungstenite,
        Some("tokio-tungstenite-batched") => Library::TungsteniteBatched,
        _ => bail!("expected a library name"),
    };
    let address = args
        .next()
        .ok_or_else(|| anyhow::anyhow!("expected bind address"))?;
    let workload = match args.next().as_deref() {
        None | Some("echo") => Workload::Echo,
        Some("telemetry") => Workload::Telemetry,
        _ => bail!("expected echo or telemetry workload"),
    };
    ensure!(args.next().is_none(), "unexpected extra argument");
    if name
        .as_deref()
        .is_some_and(|name| name.starts_with("yawc-uring"))
    {
        #[cfg(all(target_os = "linux", feature = "io-uring"))]
        return serve_uring(
            tcp_address(&address)?,
            library,
            workload,
            name.as_deref() == Some("yawc-uring-drain-32k"),
        );
        #[cfg(not(all(target_os = "linux", feature = "io-uring")))]
        bail!("the io_uring benchmark requires a Linux build with --features io-uring");
    }
    serve_tokio(&address, library, workload)
}

fn tcp_address(address: &str) -> Result<SocketAddr> {
    let address: SocketAddr = address.parse()?;
    ensure!(
        !address.ip().is_unspecified(),
        "an explicit bind address is required"
    );
    Ok(address)
}

#[tokio::main(flavor = "current_thread")]
async fn serve_tokio(address: &str, library: Library, workload: Workload) -> Result<()> {
    if let Some(path) = address.strip_prefix("unix:") {
        let listener = UnixListener::bind(path)?;
        println!("READY unix");
        loop {
            let (stream, _) = listener.accept().await?;
            tokio::spawn(connection(stream, library, workload));
        }
    }
    let listener = TcpListener::bind(tcp_address(address)?).await?;
    println!("READY {}", listener.local_addr()?.port());
    loop {
        let (stream, _) = listener.accept().await?;
        stream.set_nodelay(true)?;
        tokio::spawn(connection(stream, library, workload));
    }
}

#[cfg(all(target_os = "linux", feature = "io-uring"))]
fn serve_uring(
    address: SocketAddr,
    library: Library,
    workload: Workload,
    drain: bool,
) -> Result<()> {
    use yawc::uring::UringWebSocket;

    let runtime = tokio_uring::Runtime::new(&tokio_uring::builder())?;
    runtime.block_on(async {
        let listener = tokio_uring::net::TcpListener::bind(address)?;
        println!("READY {}", listener.local_addr()?.port());
        loop {
            let (socket, _) = listener.accept().await?;
            tokio_uring::spawn(async move {
                let ws = yawc::uring::accept(socket, yawc_options(library)).await?;
                if drain {
                    yawc_connection(
                        ws,
                        library,
                        workload,
                        UringWebSocket::poll_next_buffered_frame,
                    )
                    .await
                } else {
                    yawc_connection(ws, library, workload, poll_immediate_frame).await
                }
            });
        }
    })
}
