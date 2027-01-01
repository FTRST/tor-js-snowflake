//! WebAssembly bindings for the Snowflake client transport.
//!
//! Exposes a minimal, stream-shaped API that a host (e.g. `tor-js`'s
//! `ArtiSocketProvider`) can wrap in WHATWG `ReadableStream` /
//! `WritableStream` objects:
//!
//! ```js
//! const dialer = new SnowflakeDialer();
//! dialer.setBrokerUrl('https://snowflake-broker.torproject.net/');
//! dialer.setFingerprint('2B280B23E1107BB62ABFC40DDCC8824814F80A72');
//! const pipe = await dialer.dial();
//! const chunk = await pipe.read(16384); // Uint8Array, empty on EOF
//! await pipe.write(new Uint8Array([...]));
//! await pipe.closeWrite();
//! pipe.close();
//! ```
//!
//! Reads and writes are independent: `read()` resolves once bytes arrive,
//! while `write()` enqueues bytes immediately (it does not wait for the
//! read side), so a host can keep a read pending while writing (as TLS and
//! the Tor protocol require). A background task owns the underlying
//! WebRTC -> Turbo -> KCP -> SMUX stream and pumps bytes both ways.
//!
//! The pipe is the raw byte stream to the Snowflake bridge. The caller
//! performs the Tor link TLS handshake and protocol over it.

mod error;
mod kcp_stream;
mod retry;
mod smux;
mod snowflake_broker;
mod stream;
mod time;
mod turbo;
mod webrtc_stream;

use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use error::TorError;
use futures::channel::mpsc;
use futures::future::{Either, select};
use futures::{AsyncReadExt, AsyncWrite, AsyncWriteExt, StreamExt};
use stream::SnowflakeConfig;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::future_to_promise;

fn err_to_js(e: TorError) -> JsValue {
    JsValue::from_str(&format!("Snowflake transport error: {e}"))
}

/// Creates Snowflake client connections.
#[wasm_bindgen]
pub struct SnowflakeDialer {
    broker_url: Option<String>,
    fingerprint: Option<String>,
    timeout_ms: Option<u32>,
}

#[wasm_bindgen]
impl SnowflakeDialer {
    #[wasm_bindgen(constructor)]
    pub fn new() -> Self {
        Self {
            broker_url: None,
            fingerprint: None,
            timeout_ms: None,
        }
    }

    /// Override the Snowflake broker URL (default: Tor Project broker).
    pub fn set_broker_url(&mut self, url: String) {
        self.broker_url = Some(url);
    }

    /// Override the bridge fingerprint sent to the broker.
    pub fn set_fingerprint(&mut self, fingerprint: String) {
        self.fingerprint = Some(fingerprint);
    }

    /// Connection timeout in milliseconds (default: 60000).
    pub fn set_timeout_ms(&mut self, ms: u32) {
        self.timeout_ms = Some(ms);
    }

    /// Dial the Snowflake bridge through a volunteer proxy.
    ///
    /// Resolves to a `SnowflakePipe` once the WebRTC DataChannel and the
    /// Turbo/KCP/SMUX layers are up. Rejects on failure.
    pub fn dial(&self) -> js_sys::Promise {
        let mut config = SnowflakeConfig::new();
        if let Some(url) = &self.broker_url {
            config = config.with_broker(url.clone());
        }
        if let Some(fp) = &self.fingerprint {
            config = config.with_fingerprint(fp.clone());
        }
        if let Some(ms) = self.timeout_ms {
            config = config.with_timeout(std::time::Duration::from_millis(ms as u64));
        }

        future_to_promise(async move {
            let stream = stream::connect(config).await.map_err(err_to_js)?;
            Ok(JsValue::from(SnowflakePipe::new(stream)))
        })
    }
}

impl Default for SnowflakeDialer {
    fn default() -> Self {
        Self::new()
    }
}

/// Messages from the JS side to the pump task.
enum TxMsg {
    Data(Vec<u8>),
    CloseWrite,
}

/// Bytes received from the network, waiting to be read by JS.
#[derive(Default)]
struct RxQueue {
    chunks: VecDeque<Vec<u8>>,
    eof: bool,
    error: Option<String>,
    waker: Option<Waker>,
}

impl RxQueue {
    fn push(&mut self, chunk: Vec<u8>) -> Option<Waker> {
        self.chunks.push_back(chunk);
        self.waker.take()
    }

    fn finish(&mut self, eof: bool, error: Option<String>) -> Option<Waker> {
        self.eof = eof;
        self.error = error;
        self.waker.take()
    }
}

fn push_queue(queue: &Rc<RefCell<RxQueue>>, chunk: Vec<u8>) {
    let waker = queue.borrow_mut().push(chunk);
    if let Some(w) = waker {
        w.wake();
    }
}

fn finish_queue(queue: &Rc<RefCell<RxQueue>>, eof: bool, error: Option<String>) {
    if cfg!(debug_assertions) {
        if let Some(err) = &error {
            web_sys::console::log_1(&JsValue::from_str(&format!("PIPE error: {err}")));
        } else if eof {
            web_sys::console::log_1(&JsValue::from_str("PIPE eof"));
        }
    }
    let waker = queue.borrow_mut().finish(eof, error);
    if let Some(w) = waker {
        w.wake();
    }
}

/// Future that resolves once `max` bytes (or fewer at EOF) are available.
struct ReadFuture {
    queue: Rc<RefCell<RxQueue>>,
    max: usize,
}

impl Future for ReadFuture {
    type Output = Result<Vec<u8>, String>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let mut q = this.queue.borrow_mut();
        if let Some(err) = &q.error {
            return Poll::Ready(Err(err.clone()));
        }
        if let Some(mut chunk) = q.chunks.pop_front() {
            if chunk.len() > this.max {
                let rest = chunk.split_off(this.max);
                q.chunks.push_front(rest);
            }
            return Poll::Ready(Ok(chunk));
        }
        if q.eof {
            return Poll::Ready(Ok(Vec::new()));
        }
        q.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

struct PipeState {
    /// Bytes read from the stream, for JS to consume.
    rx: Rc<RefCell<RxQueue>>,
    /// Outbound messages to the pump task; `None` once the pipe is closed.
    tx: Option<mpsc::UnboundedSender<TxMsg>>,
    closed: bool,
}

/// A raw byte pipe to the Snowflake bridge.
#[wasm_bindgen]
pub struct SnowflakePipe {
    state: Rc<RefCell<PipeState>>,
}

#[wasm_bindgen]
impl SnowflakePipe {
    fn new(stream: stream::SnowflakeStream) -> Self {
        let (tx, rx) = mpsc::unbounded::<TxMsg>();
        let queue = Rc::new(RefCell::new(RxQueue::default()));
        spawn_pump(stream, rx, queue.clone());
        Self {
            state: Rc::new(RefCell::new(PipeState {
                rx: queue,
                tx: Some(tx),
                closed: false,
            })),
        }
    }

    /// Read up to `max` bytes. Resolves to a `Uint8Array`; an empty array
    /// means the stream reached EOF. Resolves when bytes are available, so a
    /// pending `read()` does not block `write()`.
    pub fn read(&self, max: usize) -> js_sys::Promise {
        let queue = self.state.borrow().rx.clone();
        let max = max.max(1);
        future_to_promise(async move {
            let chunk = ReadFuture { queue, max }
                .await
                .map_err(|e| JsValue::from_str(&e))?;
            Ok(js_sys::Uint8Array::from(&chunk[..]).into())
        })
    }

    /// Enqueue bytes for the bridge. Resolves immediately with the number of
    /// bytes queued; rejects if the pipe is closed.
    pub fn write(&self, data: js_sys::Uint8Array) -> js_sys::Promise {
        let bytes = data.to_vec();
        let len = bytes.len();
        let sent = {
            let s = self.state.borrow();
            if s.closed {
                Err("SnowflakePipe: closed".to_string())
            } else {
                match &s.tx {
                    Some(tx) => tx
                        .unbounded_send(TxMsg::Data(bytes))
                        .map(|_| len as f64)
                        .map_err(|_| "SnowflakePipe: closed".to_string()),
                    None => Err("SnowflakePipe: closed".to_string()),
                }
            }
        };
        match sent {
            Ok(n) => js_sys::Promise::resolve(&JsValue::from_f64(n)),
            Err(e) => js_sys::Promise::reject(&JsValue::from_str(&e)),
        }
    }

    /// Half-close the write side (SMUX FIN). Reads continue until EOF.
    pub fn close_write(&self) -> js_sys::Promise {
        let sent = {
            let s = self.state.borrow();
            if s.closed {
                Ok(())
            } else {
                match &s.tx {
                    Some(tx) => tx
                        .unbounded_send(TxMsg::CloseWrite)
                        .map_err(|_| "SnowflakePipe: closed".to_string()),
                    None => Ok(()),
                }
            }
        };
        match sent {
            Ok(()) => js_sys::Promise::resolve(&JsValue::UNDEFINED),
            Err(e) => js_sys::Promise::reject(&JsValue::from_str(&e)),
        }
    }

    /// Close the pipe and release the WebRTC connection.
    pub fn close(&self) {
        let waker = {
            let mut s = self.state.borrow_mut();
            s.closed = true;
            // Dropping the sender ends the pump task, which drops the stream.
            s.tx = None;
            let mut q = s.rx.borrow_mut();
            q.finish(true, None)
        };
        if let Some(w) = waker {
            w.wake();
        }
    }
}

/// Spawn the task that owns the Snowflake stream and pumps bytes between it
/// and the JS-facing queues.
fn spawn_pump(
    stream: stream::SnowflakeStream,
    mut rx: mpsc::UnboundedReceiver<TxMsg>,
    queue: Rc<RefCell<RxQueue>>,
) {
    wasm_bindgen_futures::spawn_local(async move {
        let mut stream = stream;
        let mut buf = vec![0u8; 16 * 1024];
        let mut write_closed = false;
        let mut rx_bytes: u64 = 0;
        let mut tx_bytes: u64 = 0;
        let mut ticks: u32 = 0;

        loop {
            // Drain any queued outbound messages first.
            loop {
                match rx.try_recv() {
                    Ok(TxMsg::Data(d)) => {
                        if let Err(e) = stream.write_all(&d).await {
                            finish_queue(&queue, false, Some(format!("write failed: {e}")));
                            return;
                        }
                    }
                    Ok(TxMsg::CloseWrite) => {
                        if !write_closed {
                            let _ = stream.close().await;
                            write_closed = true;
                        }
                    }
                    // Channel closed: JS closed the pipe.
                    Err(mpsc::TryRecvError::Closed) => {
                        finish_queue(&queue, true, None);
                        return;
                    }
                    // No message queued right now.
                    Err(mpsc::TryRecvError::Empty) => break,
                }
            }

            enum Event {
                Read(std::io::Result<usize>),
                Msg(Option<TxMsg>),
                Tick,
            }

            let ev = {
                let read_fut = stream.read(&mut buf);
                let msg_fut = rx.next();
                let tick_fut = gloo_timers::future::TimeoutFuture::new(50);
                futures::pin_mut!(read_fut, msg_fut, tick_fut);
                futures::future::poll_fn(|cx| {
                    if let Poll::Ready(r) = read_fut.as_mut().poll(cx) {
                        return Poll::Ready(Event::Read(r));
                    }
                    if let Poll::Ready(m) = msg_fut.as_mut().poll(cx) {
                        return Poll::Ready(Event::Msg(m));
                    }
                    if let Poll::Ready(()) = tick_fut.as_mut().poll(cx) {
                        return Poll::Ready(Event::Tick);
                    }
                    Poll::Pending
                })
                .await
            };

            match ev {
                Event::Read(Ok(0)) => {
                    finish_queue(&queue, true, None);
                    return;
                }
                Event::Read(Ok(n)) => {
                    rx_bytes += n as u64;
                    push_queue(&queue, buf[..n].to_vec())
                }
                Event::Read(Err(e)) => {
                    finish_queue(&queue, false, Some(format!("read failed: {e}")));
                    return;
                }
                Event::Msg(Some(TxMsg::Data(d))) => {
                    tx_bytes += d.len() as u64;
                    if let Err(e) = stream.write_all(&d).await {
                        finish_queue(&queue, false, Some(format!("write failed: {e}")));
                        return;
                    }
                }
                Event::Msg(Some(TxMsg::CloseWrite)) => {
                    if !write_closed {
                        let _ = stream.close().await;
                        write_closed = true;
                    }
                }
                Event::Msg(None) => {
                    finish_queue(&queue, true, None);
                    return;
                }
                Event::Tick => {
                    // Drive KCP timers: poll one flush so update() runs even when
                    // no reads/writes are happening (retransmits, window probes).
                    let _ = futures::future::poll_fn(|cx| {
                        Poll::Ready(Pin::new(&mut stream).poll_flush(cx))
                    })
                    .await;
                    ticks += 1;
                    if cfg!(debug_assertions) && ticks % 40 == 0 {
                        let qdepth = queue.borrow().chunks.len();
                        let msg = format!(
                            "PIPE stats rx={} tx={} queue_chunks={} write_closed={}",
                            rx_bytes, tx_bytes, qdepth, write_closed
                        );
                        web_sys::console::log_1(&JsValue::from_str(&msg));
                    }
                }
            }
        }
    });
}
