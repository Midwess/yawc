#[cfg(target_os = "linux")]
fn main() -> anyhow::Result<()> {
    use futures::SinkExt;
    use std::net::SocketAddr;
    use tokio_uring::{net::TcpListener, Runtime};
    use yawc::{uring, OpCode, Options};

    let address: SocketAddr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:9001".into())
        .parse()?;
    let runtime = Runtime::new(&tokio_uring::builder())?;
    runtime.block_on(async {
        let listener = TcpListener::bind(address)?;
        println!("Listening on {}", listener.local_addr()?);
        loop {
            let (socket, _) = listener.accept().await?;
            tokio_uring::spawn(async move {
                let mut ws = uring::accept(socket, Options::default().with_no_delay()).await?;
                loop {
                    let frame = ws.next_frame().await?;
                    match frame.opcode() {
                        OpCode::Text | OpCode::Binary => ws.send(frame).await?,
                        OpCode::Close => return ws.close().await,
                        _ => {}
                    }
                }
            });
        }
    })
}

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("This example requires Linux");
}
