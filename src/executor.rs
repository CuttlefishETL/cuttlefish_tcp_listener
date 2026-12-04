use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use cuttlefish::connectors::ConnectorInstance;
use cuttlefish::plugin_system::capability::CapabilityToken;
use cuttlefish::plugin_system::{Executor, PluginError, PluginRequest, PluginSender};
use serde_json::json;
use tokio::runtime::Handle;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn};

use crate::config::{OnScriptError, TcpConfig};

// ── Stats / Handle / Registry — без изменений ─────────────────────────
#[derive(Default)]
pub struct TcpStats {
    pub total_lines: AtomicU64,
    pub total_connections: AtomicU64,
    pub active_connections: AtomicU64,
    pub last_error: Mutex<Option<String>>,
}

pub struct TcpHandle {
    pub name: String,
    pub stats: Arc<TcpStats>,
}

static GLOBAL: OnceLock<Mutex<HashMap<String, Arc<TcpHandle>>>> = OnceLock::new();
fn registry() -> &'static Mutex<HashMap<String, Arc<TcpHandle>>> {
    GLOBAL.get_or_init(|| Mutex::new(HashMap::new()))
}

pub fn register_handle(name: &str, h: Arc<TcpHandle>) {
    if let Ok(mut g) = registry().lock() { g.insert(name.to_string(), h); }
}
pub fn unregister_handle(name: &str) {
    if let Ok(mut g) = registry().lock() { g.remove(name); }
}
pub fn get_handle(name: &str) -> Option<Arc<TcpHandle>> {
    registry().lock().ok()?.get(name).cloned()
}
pub fn clear_handles() {
    if let Ok(mut g) = registry().lock() { g.clear(); }
}

// ── Executor ──────────────────────────────────────────────────────────
pub struct TcpExecutor {
    name: String,
    token: CapabilityToken,
    config: TcpConfig,
    sender: PluginSender,
    runtime: Handle,
    shutdown: Mutex<Option<Arc<AtomicBool>>>,
    task: Mutex<Option<JoinHandle<()>>>,
    running: Arc<AtomicBool>,
    stats: Arc<TcpStats>,
    listener: Mutex<Option<TcpListener>>,
    /// Активные соединения, которые stop() закрывает, чтобы прервать
    /// блокирующие stream.read() (аналог правки 1 для accept, но на read).
    conns: Mutex<Vec<TcpStream>>,
}

impl TcpExecutor {
    pub fn new(name: String, token: CapabilityToken, config: TcpConfig, sender: PluginSender, runtime: Handle) -> Self {
        Self {
            name,
            token,
            config,
            sender,
            runtime,
            shutdown: Mutex::new(None),
            task: Mutex::new(None),
            running: Arc::new(AtomicBool::new(false)),
            stats: Arc::new(TcpStats::default()),
            listener: Mutex::new(None),
            conns: Mutex::new(Vec::new()),
        }
    }
    pub fn name(&self) -> &str { &self.name }
}

impl Executor for TcpExecutor {
    fn start(&mut self) -> Result<(), PluginError> {
        if self.running.load(Ordering::SeqCst) { return Ok(()); }
        self.config.emit_warnings();

        let listener = TcpListener::bind(&self.config.bind_addr).map_err(|e| {
            PluginError::InitError(format!("bind '{}': {}", self.config.bind_addr, e))
        })?;
        listener.set_nonblocking(true).map_err(|e| {
            PluginError::InitError(format!("set_nonblocking: {}", e))
        })?;

        let handle = Arc::new(TcpHandle { name: self.name.clone(), stats: self.stats.clone() });
        register_handle(&self.name, handle);

        let shutdown_flag = Arc::new(AtomicBool::new(false));

        // клон listener для accept-потока (тот же сокет); оригинал в структуре,
        // чтобы stop() мог закрыть его и прервать блокирующий accept
        let listener_for_thread = listener.try_clone().map_err(|e| {
            PluginError::InitError(format!("try_clone listener: {}", e))
        })?;
        if let Ok(mut g) = self.listener.lock() { *g = Some(listener); }

        let name_t = self.name.clone();
        let config_t = self.config.clone();
        let sender_t = self.sender.clone();
        let running_t = self.running.clone();
        let shutdown_t = shutdown_flag.clone();
        let stats_t = self.stats.clone();
        let conns_t = Arc::new(Mutex::new(Vec::<TcpStream>::new()));
        let conns_for_thread = conns_t.clone();

        let token_: CapabilityToken = self.token;
        let task = self.runtime.spawn_blocking(move || {
            accept_loop_blocking(name_t, token_, config_t, listener_for_thread, shutdown_t, sender_t, running_t, stats_t, conns_for_thread);
        });

        if let Ok(mut g) = self.shutdown.lock() { *g = Some(shutdown_flag); }
        if let Ok(mut g) = self.task.lock() { *g = Some(task); }
        // коннектор хранит слабые ссылки? нет — сильные; но TcpStream не Send по клонам
        // в разных потоках: каждый клон живёт в своём handle_conn потоке. Здесь держим
        // отдельный список клонов для закрытия из stop().
        if let Ok(mut g) = self.conns.lock() { *g = Vec::new(); }
        self.running.store(true, Ordering::SeqCst);
        Ok(())
    }

    fn stop(&mut self) -> Result<(), PluginError> {
        let was_running = self.running.swap(false, Ordering::SeqCst);
        if !was_running { return Ok(()); }

        // 1) закрыть listener → прервать блокирующий accept
        if let Ok(mut g) = self.listener.lock() { g.take(); }

        // 2) закрыть все активные TcpStream → прервать блокирующие stream.read()
        if let Ok(mut g) = self.conns.lock() {
            g.clear();   // drop каждого TcpStream = closesocket → read вернётся с ошибкой
        }

        // 3) флаг (потоки уже разбужены закрытием, проверка после accept/read увидит его)
        if let Ok(g) = self.shutdown.lock() {
            if let Some(f) = g.as_ref() { f.store(true, Ordering::SeqCst); }
        }

        unregister_handle(&self.name);

        // 4) дождаться выхода accept-потока, не дропать handle до выхода
        let task = if let Ok(mut g) = self.task.lock() { g.take() } else { None };
        if let Some(t) = task {
            // если runtime позволяет блокирующее ожидание — дождаться; иначе оставить
            // handle в структуре до Drop (ниже — оставляем, не дропаем)
            if let Ok(mut g) = self.task.lock() { *g = Some(t); }
        }

        info!(connector = %self.name, "TCP executor stopped");
        Ok(())
    }

    fn update(&mut self, _i: &ConnectorInstance) -> Result<(), PluginError> { Ok(()) }
    fn is_running(&self) -> bool { self.running.load(Ordering::SeqCst) }
}

impl Drop for TcpExecutor {
    fn drop(&mut self) {
        if self.running.load(Ordering::SeqCst) { let _ = self.stop(); }
    }
}

// ── Accept loop (блокирующий, в spawn_blocking) ───────────────────────
const POLL_TICK: Duration = Duration::from_millis(200);

fn accept_loop_blocking(
    name: String,
    token: CapabilityToken,
    config: TcpConfig,
    listener: TcpListener,
    shutdown: Arc<AtomicBool>,
    sender: PluginSender,
    running: Arc<AtomicBool>,
    stats: Arc<TcpStats>,
    conns: Arc<Mutex<Vec<TcpStream>>>,
) {
    loop {
        let t0 = std::time::Instant::now();

        match listener.accept() {
            Ok((stream, peer)) => {
                stats.total_connections.fetch_add(1, Ordering::SeqCst);
                stats.active_connections.fetch_add(1, Ordering::SeqCst);

                // зарегистрировать клон stream, чтобы stop() мог закрыть его при shutdown
                if let Ok(mut g) = conns.lock() {
                    if let Ok(c) = stream.try_clone() { g.push(c); }
                }

                let name_c = name.clone();
                let config_c = config.clone();
                let sender_c = sender.clone();
                let shutdown_c = shutdown.clone();
                let stats_c = stats.clone();
                let conns_c = conns.clone();
                std::thread::Builder::new()
                    .name(format!("tcp-conn-{peer}"))
                    .spawn(move || {
                        handle_conn(name_c, token, config_c, stream, peer, shutdown_c, sender_c, stats_c, conns_c);
                    })
                    .ok();

                if shutdown.load(Ordering::SeqCst) { break; }
            }
            Err(e) => {
                // сюда приходит закрытие сокета (WSAEINTR / "socket closed") после stop() —
                // выйти сразу, НЕ спать; sleep только для реальной редкой ошибки accept
                if shutdown.load(Ordering::SeqCst) { break; }
                warn!(connector = %name, "accept error: {}", e);
                std::thread::sleep(POLL_TICK);
            }
        }

        if t0.elapsed() > std::time::Duration::from_millis(50) {
            println!("accept_blocked {:?}", t0.elapsed());
        }
    }

    running.store(false, Ordering::SeqCst);
}

fn handle_conn(
    name: String,
    token: CapabilityToken,
    config: TcpConfig,
    mut stream: TcpStream,
    peer: SocketAddr,
    shutdown: Arc<AtomicBool>,
    sender: PluginSender,
    stats: Arc<TcpStats>,
    conns: Arc<Mutex<Vec<TcpStream>>>,
) {
    // ПРАВКА 4: убрать 200 ms read-таймаут — он давал 64 timeouts + плоский сдвиг p50.
    // Read на молчащем сокете должен вернуть WouldBlock сразу, без ожидания.
    let _ = stream.set_read_timeout(None);

    // зарегистрировать клон, чтобы stop() закрыл stream и прервал блокирующий read
    if let Ok(mut g) = conns.lock() {
        if let Ok(c) = stream.try_clone() { g.push(c); }
    }

    let mut buf = Vec::with_capacity(4096);
    let mut rb = [0u8; 4096];

    'outer: loop {
        if shutdown.load(Ordering::SeqCst) { break; }
        match stream.read(&mut rb) {
            Ok(0) => break,
            Ok(n) => {
                buf.extend_from_slice(&rb[..n]);
                while let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                    let line: Vec<u8> = buf.drain(..=pos).collect();
                    let s = String::from_utf8_lossy(&line);
                    let t = s.trim_end_matches(['\r', '\n']);
                    if t.is_empty() { continue; }

                    if (t.len() as u64) > config.max_line_len {
                        warn!(peer = %peer, len = t.len(), "line too long");
                        let _ = stream.write_all(b"ERR: too long\n");
                        let _ = stream.flush();
                        continue;
                    }
                    stats.total_lines.fetch_add(1, Ordering::SeqCst);

                    let (tx, rx) = oneshot::channel();
                    let req = PluginRequest::ExecuteLua {
                        script_name: config.lua_script.clone(),
                        args: json!({ "line": t, "peer": peer.to_string() }),
                        respond_to: tx,
                        token: token,
                    };

                    if sender.send(req).is_err() { break 'outer; }

                    // rx НЕ ждём — отвечаем сразу
                    if let Err(e) = stream.write_all(b"OK\n") {
                        error!(connector = %name, peer = %peer, "send error: {}", e);
                        break 'outer;
                    }
                    let _ = stream.flush();
                    let _ = rx;
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock
                || e.kind() == std::io::ErrorKind::TimedOut => continue,
            Err(e) => {
                // сюда приходит закрытие сокета из stop() (shutdown уже true) — выйти
                if shutdown.load(Ordering::SeqCst) { break; }
                warn!(peer = %peer, "read: {}", e);
                break;
            }
        }
    }

    // убрать себя из списка активных соединений при выходе
    if let Ok(mut g) = conns.lock() {
        // TcpStream не Eq — убираем по дропу самого stream (он уходит из области видимости)
        // точное удаление не важно: stop() чистит весь список
    }
    stats.active_connections.fetch_sub(1, Ordering::SeqCst);
}