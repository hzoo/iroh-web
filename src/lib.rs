use std::{cell::Cell, future::Future, pin::pin, rc::Rc, str::FromStr};

use iroh::{
    endpoint::{presets, ConnectionError, QuicTransportConfig, RelayMode, VarInt},
    EndpointAddr, EndpointId, RelayMap, RelayUrl, SecretKey,
};
use iroh_tickets::endpoint::EndpointTicket;
use js_sys::{Object, Reflect, Uint8Array};
use n0_future::{future::race, task};
use tokio::sync::{mpsc, Mutex, Notify};
use wasm_bindgen::prelude::*;

type Result<T> = std::result::Result<T, JsError>;

fn err(error: impl std::fmt::Display) -> JsError {
    JsError::new(&error.to_string())
}

fn opt_u32(options: &JsValue, name: &str) -> Result<Option<u32>> {
    if options.is_undefined() || options.is_null() {
        return Ok(None);
    }
    let value = Reflect::get(options, &name.into())
        .map_err(|_| JsError::new("options must be an object"))?;
    if value.is_undefined() || value.is_null() {
        return Ok(None);
    }
    let Some(n) = value.as_f64() else {
        return Err(JsError::new(&format!("{name} must be a number")));
    };
    if !n.is_finite() || n < 0.0 || n > u32::MAX as f64 || n.fract() != 0.0 {
        return Err(JsError::new(&format!(
            "{name} must be a non-negative integer"
        )));
    }
    Ok(Some(n as u32))
}

fn opt_string_array(options: &JsValue, name: &str) -> Result<Option<Vec<String>>> {
    if options.is_undefined() || options.is_null() {
        return Ok(None);
    }
    let value = Reflect::get(options, &name.into())
        .map_err(|_| JsError::new("options must be an object"))?;
    if value.is_undefined() || value.is_null() {
        return Ok(None);
    }
    if !js_sys::Array::is_array(&value) {
        return Err(JsError::new(&format!("{name} must be an array of strings")));
    }
    let items = js_sys::Array::from(&value)
        .iter()
        .map(|item| {
            item.as_string()
                .ok_or_else(|| JsError::new(&format!("{name} must be an array of strings")))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Some(items))
}

#[wasm_bindgen(start)]
fn start() {
    console_error_panic_hook::set_once();
}

#[wasm_bindgen]
pub struct Endpoint {
    inner: iroh::Endpoint,
    incoming: Mutex<mpsc::Receiver<iroh::endpoint::Connection>>,
    closed: Rc<Notify>,
    is_closed: Rc<Cell<bool>>,
}

#[wasm_bindgen]
impl Endpoint {
    pub async fn create(options: JsValue) -> Result<Endpoint> {
        const DEFAULT_MAX_BIDI_STREAMS: u32 = 16;
        const DEFAULT_MAX_UNI_STREAMS: u32 = 16;
        const DEFAULT_STREAM_RECEIVE_WINDOW: u32 = 1024 * 1024;
        const DEFAULT_RECEIVE_WINDOW: u32 = 4 * 1024 * 1024;

        let mut transport = QuicTransportConfig::builder();
        let max_bidi = opt_u32(&options, "maxBidiStreams")?.unwrap_or(DEFAULT_MAX_BIDI_STREAMS);
        transport = transport.max_concurrent_bidi_streams(max_bidi.into());
        let max_uni = opt_u32(&options, "maxUniStreams")?.unwrap_or(DEFAULT_MAX_UNI_STREAMS);
        transport = transport.max_concurrent_uni_streams(max_uni.into());
        if let Some(ms) = opt_u32(&options, "idleTimeoutMs")? {
            transport = transport.max_idle_timeout(Some(VarInt::from_u32(ms).into()));
        }
        if let Some(n) = opt_u32(&options, "sendWindow")? {
            transport = transport.send_window(n.into());
        }
        let stream_rx = opt_u32(&options, "streamReceiveWindow")?.unwrap_or(DEFAULT_STREAM_RECEIVE_WINDOW);
        transport = transport.stream_receive_window(stream_rx.into());
        let conn_rx = opt_u32(&options, "receiveWindow")?.unwrap_or(DEFAULT_RECEIVE_WINDOW);
        transport = transport.receive_window(conn_rx.into());

        let alpns: Vec<Vec<u8>> = opt_string_array(&options, "alpns")?
            .unwrap_or_default()
            .into_iter()
            .map(String::into_bytes)
            .collect();
        let accepts = !alpns.is_empty();

        let mut builder = iroh::Endpoint::builder(presets::N0)
            .alpns(alpns)
            .transport_config(transport.build());

        if let Some(relays) = opt_string_array(&options, "relays")? {
            if relays.is_empty() {
                return Err(JsError::new("relays must not be empty"));
            }
            let urls = relays
                .into_iter()
                .map(|url| RelayUrl::from_str(&url).map_err(err))
                .collect::<Result<Vec<_>>>()?;
            builder = builder.relay_mode(RelayMode::Custom(urls.into_iter().collect::<RelayMap>()));
        }

        if !options.is_undefined() && !options.is_null() {
            if let Ok(key) = Reflect::get(&options, &"secretKey".into()) {
                if !key.is_undefined() && !key.is_null() {
                    let array = key
                        .dyn_into::<Uint8Array>()
                        .map_err(|_| JsError::new("secretKey must be a Uint8Array"))?;
                    if array.length() != 32 {
                        return Err(JsError::new("secretKey must be 32 bytes"));
                    }
                    let mut bytes = [0u8; 32];
                    array.copy_to(&mut bytes);
                    builder = builder.secret_key(SecretKey::from_bytes(&bytes));
                }
            }
        }
        let inner = builder.bind().await.map_err(err)?;

        let closed = Rc::new(Notify::new());
        let is_closed = Rc::new(Cell::new(false));

        let (tx, rx) = mpsc::channel(16);
        if accepts {
            let endpoint = inner.clone();
            let closed = closed.clone();
            let is_closed = is_closed.clone();
            task::spawn(async move {
                loop {
                    if is_closed.get() || endpoint.is_closed() {
                        break;
                    }
                    let mut on_close = pin!(closed.notified());
                    on_close.as_mut().enable();
                    if is_closed.get() || endpoint.is_closed() {
                        break;
                    }
                    let Some(permit) = race(
                        async { tx.clone().reserve_owned().await.ok() },
                        async {
                            on_close.as_mut().await;
                            None
                        },
                    )
                    .await
                    else {
                        break;
                    };
                    let incoming = race(
                        endpoint.accept(),
                        race(
                            async {
                                tx.closed().await;
                                None
                            },
                            async {
                                on_close.await;
                                None
                            },
                        ),
                    )
                    .await;
                    let Some(incoming) = incoming else {
                        break;
                    };
                    task::spawn(async move {
                        if let Ok(connection) = incoming.await {
                            permit.send(connection);
                        }
                    });
                }
            });
        }
        Ok(Endpoint {
            inner,
            incoming: Mutex::new(rx),
            closed,
            is_closed,
        })
    }

    #[wasm_bindgen(getter)]
    pub fn id(&self) -> String {
        self.inner.id().to_string()
    }

    pub async fn online(&self) -> Result<()> {
        if self.is_closed.get() || self.inner.is_closed() {
            return Err(JsError::new("endpoint closed"));
        }
        let mut on_close = pin!(self.closed.notified());
        on_close.as_mut().enable();
        if self.is_closed.get() || self.inner.is_closed() {
            return Err(JsError::new("endpoint closed"));
        }
        race(
            async {
                self.inner.online().await;
                Ok(())
            },
            async {
                on_close.await;
                Err(JsError::new("endpoint closed"))
            },
        )
        .await
    }

    pub fn ticket(&self) -> String {
        EndpointTicket::new(self.inner.addr()).to_string()
    }

    pub async fn connect(&self, target: String, alpn: String) -> Result<Connection> {
        let addr = match target.parse::<EndpointTicket>() {
            Ok(ticket) => ticket.endpoint_addr().clone(),
            Err(_) => EndpointAddr::new(
                target
                    .parse::<EndpointId>()
                    .map_err(|_| JsError::new("target is not a ticket or endpoint id"))?,
            ),
        };
        let inner = self
            .inner
            .connect(addr, alpn.as_bytes())
            .await
            .map_err(err)?;
        Ok(Connection { inner })
    }

    pub async fn accept(&self) -> Option<Connection> {
        let inner = self.incoming.lock().await.recv().await?;
        Some(Connection { inner })
    }

    pub async fn close(&self) {
        self.is_closed.set(true);
        self.closed.notify_waiters();
        self.inner.close().await;
    }
}

#[wasm_bindgen]
pub struct Connection {
    inner: iroh::endpoint::Connection,
}

#[wasm_bindgen]
impl Connection {
    #[wasm_bindgen(getter, js_name = remoteId)]
    pub fn remote_id(&self) -> String {
        self.inner.remote_id().to_string()
    }

    #[wasm_bindgen(getter)]
    pub fn alpn(&self) -> String {
        String::from_utf8_lossy(self.inner.alpn()).into_owned()
    }

    #[wasm_bindgen(getter, js_name = isClosed)]
    pub fn is_closed(&self) -> bool {
        self.inner.close_reason().is_some()
    }

    #[wasm_bindgen(js_name = openBi)]
    pub async fn open_bi(&self) -> Result<js_sys::Array> {
        let (send, recv) = self.inner.open_bi().await.map_err(err)?;
        Ok(pair(send, recv))
    }

    #[wasm_bindgen(js_name = acceptBi)]
    pub async fn accept_bi(&self) -> Result<js_sys::Array> {
        let (send, recv) = self.inner.accept_bi().await.map_err(err)?;
        Ok(pair(send, recv))
    }

    #[wasm_bindgen(js_name = openUni)]
    pub async fn open_uni(&self) -> Result<SendStream> {
        Ok(SendStream::new(self.inner.open_uni().await.map_err(err)?))
    }

    #[wasm_bindgen(js_name = acceptUni)]
    pub async fn accept_uni(&self) -> Result<RecvStream> {
        Ok(RecvStream::new(self.inner.accept_uni().await.map_err(err)?))
    }

    pub fn close(&self, code: u32, reason: String) {
        self.inner.close(code.into(), reason.as_bytes());
    }

    pub async fn closed(&self) -> JsValue {
        let error = self.inner.closed().await;
        let (kind, code, reason) = match &error {
            ConnectionError::ApplicationClosed(close) => (
                "peer",
                Some(close.error_code.into_inner() as f64),
                String::from_utf8_lossy(&close.reason).into_owned(),
            ),
            ConnectionError::LocallyClosed => ("local", None, String::new()),
            ConnectionError::TimedOut => ("timeout", None, error.to_string()),
            _ => ("error", None, error.to_string()),
        };
        let out = Object::new();
        let _ = Reflect::set(&out, &"kind".into(), &kind.into());
        if let Some(code) = code {
            let _ = Reflect::set(&out, &"code".into(), &code.into());
        }
        let _ = Reflect::set(&out, &"reason".into(), &reason.into());
        out.into()
    }
}

fn pair(send: iroh::endpoint::SendStream, recv: iroh::endpoint::RecvStream) -> js_sys::Array {
    js_sys::Array::of2(
        &SendStream::new(send).into(),
        &RecvStream::new(recv).into(),
    )
}

struct Half<S> {
    stream: Mutex<S>,
    aborted: Cell<bool>,
    interrupt: Notify,
}

impl<S> Half<S> {
    fn new(stream: S) -> Rc<Self> {
        Rc::new(Self {
            stream: Mutex::new(stream),
            aborted: Cell::new(false),
            interrupt: Notify::new(),
        })
    }

    fn abort(&self) {
        self.aborted.set(true);
        self.interrupt.notify_waiters();
    }

    async fn run<T>(&self, work: impl Future<Output = Result<T>>, what: &str) -> Result<T> {
        if self.aborted.get() {
            return Err(JsError::new(what));
        }
        let mut notified = pin!(self.interrupt.notified());
        notified.as_mut().enable();
        if self.aborted.get() {
            return Err(JsError::new(what));
        }
        race(work, async {
            notified.await;
            Err(JsError::new(what))
        })
        .await
    }
}

#[wasm_bindgen]
pub struct SendStream {
    half: Rc<Half<iroh::endpoint::SendStream>>,
}

impl SendStream {
    fn new(stream: iroh::endpoint::SendStream) -> Self {
        Self {
            half: Half::new(stream),
        }
    }
}

#[wasm_bindgen]
impl SendStream {
    pub async fn write(&self, bytes: Vec<u8>) -> Result<()> {
        let half = self.half.clone();
        let work = async {
            let mut stream = half.stream.lock().await;
            if half.aborted.get() {
                return Err(JsError::new("stream reset"));
            }
            stream.write_chunk(bytes.into()).await.map_err(err)
        };
        self.half.run(work, "stream reset").await
    }

    pub async fn finish(&self) -> Result<()> {
        let half = self.half.clone();
        let work = async {
            let mut stream = half.stream.lock().await;
            if half.aborted.get() {
                return Err(JsError::new("stream reset"));
            }
            stream.finish().map_err(err)
        };
        self.half.run(work, "stream reset").await
    }

    pub fn reset(&self, code: u32) {
        self.half.abort();
        let half = self.half.clone();
        task::spawn(async move {
            let _ = half.stream.lock().await.reset(code.into());
        });
    }

    #[wasm_bindgen(js_name = setPriority)]
    pub fn set_priority(&self, priority: i32) {
        let half = self.half.clone();
        task::spawn(async move {
            let _ = half.stream.lock().await.set_priority(priority);
        });
    }
}

#[wasm_bindgen]
pub struct RecvStream {
    half: Rc<Half<iroh::endpoint::RecvStream>>,
}

impl RecvStream {
    fn new(stream: iroh::endpoint::RecvStream) -> Self {
        Self {
            half: Half::new(stream),
        }
    }
}

#[wasm_bindgen]
impl RecvStream {
    pub async fn read(&self, max: u32) -> Result<Option<Uint8Array>> {
        if max == 0 {
            return Err(JsError::new("max must be at least 1"));
        }
        let half = self.half.clone();
        let work = async {
            let mut stream = half.stream.lock().await;
            if half.aborted.get() {
                return Err(JsError::new("stream stopped"));
            }
            let chunk = stream.read_chunk(max as usize).await.map_err(err)?;
            Ok(chunk.map(|bytes| Uint8Array::from(&bytes[..])))
        };
        self.half.run(work, "stream stopped").await
    }

    #[wasm_bindgen(js_name = readExact)]
    pub async fn read_exact(&self, len: u32) -> Result<Option<Uint8Array>> {
        if self.half.aborted.get() {
            return Err(JsError::new("stream stopped"));
        }
        let target = len as usize;
        if target == 0 {
            return Ok(Some(Uint8Array::new_with_length(0)));
        }
        let half = self.half.clone();
        let work = async {
            let mut stream = half.stream.lock().await;
            if half.aborted.get() {
                return Err(JsError::new("stream stopped"));
            }
            let Some(first) = stream.read_chunk(target).await.map_err(err)? else {
                return Ok(None);
            };
            if first.len() == target {
                return Ok(Some(Uint8Array::from(&first[..])));
            }
            let out = Uint8Array::new_with_length(len);
            let mut filled = first.len();
            out.subarray(0, filled as u32).copy_from(&first);
            drop(first);
            while filled < target {
                match stream.read_chunk(target - filled).await.map_err(err)? {
                    Some(chunk) => {
                        let start = filled as u32;
                        filled += chunk.len();
                        out.subarray(start, filled as u32).copy_from(&chunk);
                    }
                    None => return Err(JsError::new("stream ended mid-read")),
                }
            }
            Ok(Some(out))
        };
        self.half.run(work, "stream stopped").await
    }

    pub fn stop(&self, code: u32) {
        self.half.abort();
        let half = self.half.clone();
        task::spawn(async move {
            let _ = half.stream.lock().await.stop(code.into());
        });
    }
}
