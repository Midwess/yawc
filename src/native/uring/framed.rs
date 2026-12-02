use std::{
    future::Future,
    io, mem,
    net::Shutdown,
    pin::Pin,
    rc::Rc,
    task::{ready, Context, Poll},
};

use bytes::BytesMut;
use futures_util::{Sink, Stream};
use reusable_box_future::ReusableLocalBoxFuture;
use tokio_uring::{
    buf::{BoundedBuf, Slice},
    net::TcpStream,
    InFlightOneshot, WriteData, WriteTransform,
};
use tokio_util::codec::{Decoder, Encoder};

use crate::{codec, streaming::FrameTransport, Frame, Negotiation, Result, Role, WebSocketError};

use super::super::streaming::DEFAULT_BUFFER_CAPACITY;

type PendingWrite = InFlightOneshot<WriteData<Slice<BytesMut>>, WriteTransform<Slice<BytesMut>>>;

#[doc(hidden)]
pub struct UringFramed {
    socket: Rc<TcpStream>,
    codec: codec::Codec,
    read_buffer: BytesMut,
    write_buffer: BytesMut,
    read: Option<ReusableLocalBoxFuture<(io::Result<usize>, BytesMut)>>,
    write: Option<PendingWrite>,
    reading: bool,
    read_closed: bool,
    write_failed: bool,
    read_capacity: usize,
    backpressure_boundary: usize,
}

impl UringFramed {
    pub(super) fn new(
        socket: TcpStream,
        role: Role,
        mut read_buffer: BytesMut,
        options: &Negotiation,
    ) -> Self {
        let read_capacity = options
            .read_buffer_capacity
            .unwrap_or(DEFAULT_BUFFER_CAPACITY);
        read_buffer.reserve(read_capacity.saturating_sub(read_buffer.len()));
        Self {
            socket: Rc::new(socket),
            codec: codec::Codec::from((
                codec::Decoder::new(role, options.max_payload_read),
                codec::Encoder::new(role),
            )),
            read_buffer,
            write_buffer: BytesMut::with_capacity(
                options
                    .write_buffer_capacity
                    .unwrap_or(DEFAULT_BUFFER_CAPACITY),
            ),
            read: None,
            write: None,
            reading: false,
            read_closed: false,
            write_failed: false,
            read_capacity,
            backpressure_boundary: options
                .max_backpressure_write_boundary
                .unwrap_or(DEFAULT_BUFFER_CAPACITY),
        }
    }

    pub(in crate::native) fn decode_buffered(&mut self) -> Result<Option<Frame>> {
        if self.read_closed {
            return Err(WebSocketError::ConnectionClosed);
        }
        if self.reading {
            return Ok(None);
        }
        let result = self.codec.decode(&mut self.read_buffer);
        self.read_closed = result.is_err();
        result
    }

    fn poll_frame(&mut self, cx: &mut Context<'_>) -> Poll<Result<Option<Frame>>> {
        loop {
            if !self.reading {
                if let Some(frame) = self.codec.decode(&mut self.read_buffer)? {
                    return Poll::Ready(Ok(Some(frame)));
                }

                // An empty buffer can reclaim the consumed prefix without moving payload bytes.
                if self.read_buffer.is_empty() {
                    let _ = self.read_buffer.try_reclaim(self.read_capacity);
                }
                self.read_buffer.reserve(1);
                let socket = Rc::clone(&self.socket);
                let buffer = mem::take(&mut self.read_buffer);
                let read = async move {
                    let offset = buffer.len();
                    let (result, buffer) = socket.read(buffer.slice(offset..)).await;
                    (result, buffer.into_inner())
                };
                match &mut self.read {
                    Some(slot) => slot.set(read),
                    None => self.read = Some(ReusableLocalBoxFuture::new(read)),
                }
                self.reading = true;
            }

            let (result, buffer) = ready!(self.read.as_mut().expect("pending read").poll(cx));
            self.reading = false;
            self.read_buffer = buffer;
            if result? == 0 {
                return Poll::Ready(self.codec.decode_eof(&mut self.read_buffer));
            }
        }
    }
}

impl Stream for UringFramed {
    type Item = Result<Frame>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.read_closed {
            return Poll::Ready(None);
        }
        let result = ready!(self.poll_frame(cx));
        self.read_closed = !matches!(result, Ok(Some(_)));
        Poll::Ready(result.transpose())
    }
}

impl Sink<Frame> for UringFramed {
    type Error = WebSocketError;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        if self.has_write_capacity() {
            return Poll::Ready(Ok(()));
        }
        self.poll_flush(cx)
    }

    fn start_send(self: Pin<&mut Self>, frame: Frame) -> Result<()> {
        let this = self.get_mut();
        this.codec.encode(frame, &mut this.write_buffer)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        if self.write_failed {
            return Poll::Ready(Err(WebSocketError::ConnectionClosed));
        }
        if self.write.is_none() {
            if self.write_buffer.is_empty() {
                return Poll::Ready(Ok(()));
            }
            let buffer = mem::take(&mut self.write_buffer);
            let end = buffer.len();
            self.write = Some(self.socket.write(buffer.slice(..end)).submit());
        }

        loop {
            let pending = self.write.as_mut().expect("pending write");
            let (result, slice) = ready!(Pin::new(pending).poll(cx));
            let result = match result {
                Ok(0) => Err(io::ErrorKind::WriteZero.into()),
                Ok(written) if written < slice.len() => {
                    self.write = Some(self.socket.write(slice.slice(written..)).submit());
                    continue;
                }
                Ok(_) => Ok(()),
                Err(error) => Err(error),
            };
            self.write = None;
            self.write_failed = result.is_err();
            self.write_buffer = slice.into_inner();
            self.write_buffer.clear();
            return Poll::Ready(result.map_err(Into::into));
        }
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        ready!(self.as_mut().poll_flush(cx))?;
        Poll::Ready(self.socket.shutdown(Shutdown::Write).map_err(Into::into))
    }
}

impl FrameTransport for UringFramed {
    fn read_buffer(&self) -> &BytesMut {
        &self.read_buffer
    }

    fn read_buffer_mut(&mut self) -> &mut BytesMut {
        &mut self.read_buffer
    }

    fn write_buffer(&self) -> &BytesMut {
        &self.write_buffer
    }

    fn write_buffer_mut(&mut self) -> &mut BytesMut {
        &mut self.write_buffer
    }

    fn backpressure_boundary(&self) -> usize {
        self.backpressure_boundary
    }

    fn has_write_capacity(&self) -> bool {
        self.write.is_none()
            && !self.write_failed
            && self.write_buffer.len() < self.backpressure_boundary
    }
}

impl Drop for UringFramed {
    fn drop(&mut self) {
        if self.reading || self.write.is_some() {
            let _ = self.socket.shutdown(Shutdown::Both);
        }
    }
}
