#![cfg(all(target_os = "linux", feature = "io-uring"))]

use anyhow::Result;
use bytes::BytesMut;
use futures::{FutureExt, SinkExt};
use tokio_uring::{
    buf::BoundedBuf,
    net::{TcpListener, TcpStream},
    Runtime,
};
use yawc::{uring, Frame, OpCode, Options, Role};

#[test]
fn round_trip_over_caller_runtime() -> Result<()> {
    let runtime = Runtime::new(&tokio_uring::builder())?;
    runtime.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0".parse()?)?;
        let address = listener.local_addr()?;
        let options = Options::default()
            .with_read_buffer_capacity(1024)
            .with_write_buffer_capacity(1024)
            .with_max_fragment_size(4096)
            .with_no_delay();
        let payload: Vec<u8> = (0..256 * 1024).map(|index| (index % 251) as u8).collect();
        let server = async {
            let (socket, _) = listener.accept().await?;
            let mut ws = uring::accept(socket, options.clone()).await?;
            let frame = ws.next_frame().await?;
            assert_eq!(frame.payload().as_ref(), payload);
            ws.send(frame).await?;
            assert_eq!(ws.next_frame().await?.opcode(), OpCode::Close);
            ws.close().await?;
            Ok::<_, anyhow::Error>(())
        };
        let client = async {
            let socket = TcpStream::connect(address).await?;
            let mut ws = uring::handshake(
                format!("ws://{address}/echo?query=1").parse()?,
                socket,
                options.clone(),
            )
            .await?;
            ws.send(Frame::binary(payload.clone())).await?;
            assert_eq!(ws.next_frame().await?.payload().as_ref(), payload);
            ws.close().await?;
            assert_eq!(ws.next_frame().await?.opcode(), OpCode::Close);
            Ok::<_, anyhow::Error>(())
        };

        futures::future::try_join(server, client).await?;
        Ok(())
    })
}

#[test]
fn preserves_frame_bytes_read_with_the_upgrade() -> Result<()> {
    let runtime = Runtime::new(&tokio_uring::builder())?;
    runtime.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0".parse()?)?;
        let address = listener.local_addr()?;
        let server = async {
            let (socket, _) = listener.accept().await?;
            let mut ws = uring::accept(socket, Options::default()).await?;
            assert_eq!(ws.next_frame().await?.payload().as_ref(), b"ok");
            Ok::<_, anyhow::Error>(())
        };
        let client = async {
            let socket = TcpStream::connect(address).await?;
            let mut bytes = b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n".to_vec();
            bytes.extend_from_slice(&[0x82, 0x82, 1, 2, 3, 4, b'o' ^ 1, b'k' ^ 2]);
            socket.write_all(bytes).await.0?;
            let mut reply = Vec::new();
            while !reply.ends_with(b"\r\n\r\n") {
                let (result, chunk) = socket.read(Vec::with_capacity(256)).await;
                assert!(result? > 0);
                reply.extend_from_slice(&chunk);
            }
            assert!(reply.starts_with(b"HTTP/1.1 101 "));
            Ok::<_, anyhow::Error>(())
        };

        futures::future::try_join(server, client).await?;
        Ok(())
    })
}

#[test]
fn dropping_a_pending_server_handshake_closes_the_socket() -> Result<()> {
    let runtime = Runtime::new(&tokio_uring::builder())?;
    runtime.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0".parse()?)?;
        let peer = TcpStream::connect(listener.local_addr()?).await?;
        let (socket, _) = listener.accept().await?;
        assert!(uring::accept(socket, Options::default())
            .now_or_never()
            .is_none());

        let (result, _) = peer.read(Vec::with_capacity(1)).await;
        assert_eq!(result?, 0);
        Ok(())
    })
}

#[test]
fn drains_buffered_frames_then_resumes_socket_reads() -> Result<()> {
    let runtime = Runtime::new(&tokio_uring::builder())?;
    runtime.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0".parse()?)?;
        let peer = TcpStream::connect(listener.local_addr()?).await?;
        let (socket, _) = listener.accept().await?;
        let first = [0x82, 0x81, 1, 2, 3, 4, b'a' ^ 1];
        let mut prefix = BytesMut::from(first.as_slice());
        prefix.extend_from_slice(&[0x89, 0x81, 1, 2, 3, 4, b'p' ^ 1]);
        prefix.extend_from_slice(&[0x02, 0x81, 1, 2, 3, 4, b'f' ^ 1]);
        prefix.extend_from_slice(&[0x80, 0x81, 1, 2, 3, 4, b'g' ^ 1]);
        prefix.extend_from_slice(&[0x82, 0x82, 1, 2, 3, 4, b'b' ^ 1]);
        let mut ws = uring::from_stream(socket, Role::Server, prefix, None, Options::default())?;

        assert_eq!(ws.next_frame().await?.payload().as_ref(), b"a");
        assert_eq!(
            ws.next_buffered_frame().await?.unwrap().opcode(),
            OpCode::Ping
        );
        assert_eq!(
            ws.next_buffered_frame().await?.unwrap().payload().as_ref(),
            b"fg"
        );
        assert!(ws.next_buffered_frame().await?.is_none());

        let mut reply = Vec::with_capacity(3);
        while reply.len() < 3 {
            let offset = reply.len();
            let (result, buffer) = peer.read(reply.slice(offset..)).await;
            assert!(result? > 0);
            reply = buffer.into_inner();
        }
        assert_eq!(reply, [0x8a, 1, b'p']);
        peer.write_all(vec![b'c' ^ 2]).await.0?;
        assert_eq!(ws.next_frame().await?.payload().as_ref(), b"bc");
        Ok(())
    })
}
