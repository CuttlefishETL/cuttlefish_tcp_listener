use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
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
use tracing::{error, info, warn};

use crate::config::{OnScriptError, TcpConfig};

// ─────────────────────────────────────────────────────────────────────
// Stats
// ─────────────────────────────────────────────────────────────────────
#[derive(Default)]
pub struct TcpStats {
    pub total_lines: AtomicU64,
    pub total_connections: AtomicU64,
    pub active_connections: AtomicU64,
    pub lua_errors: AtomicU64,
    pub last_error: Mutex<Option<String>>,
    // Диагностика задержек на горячих точках.
    pub slow_accepts: AtomicU64,
    pub slow_accept_ns: AtomicU64,
    pub send_blocked: AtomicU64,
    pub send_blocked_ns: AtomicU64,
    // Сколько раз блокировались на ожидании ответа Lua и суммарное время.
    pub lua_wait_blocked: AtomicU64,
    pub lua_wait_ns: AtomicU64,
}

impl TcpStats {
    fn set_last_error(&self, message: String) {
        if let Ok(mut g) = self.last_error.lock() {
            *g = Some(message);
        }
    }
}

// ─────────────────────────────────────────────────────────────────────
// Handle / Registry
// ─────────────────────────────────────────────────────────────────────
pub struct TcpHandle {
    pub name: String,
    pub stats: Arc<TcpStats>,
}

static GLOBAL: OnceLock<Mutex<HashMap<String, Arc<TcpHandle>>>> = OnceLock::new();

fn registry() -> &'static Mutex<HashMap<String, Arc<TcpHandle>>> {
    GLOBAL.get_or_init(|| Mutex::new(HashMap::new()))
}

pub fn register_handle(name: &str, h: Arc<TcpHandle>) {
    if let Ok(mut g) = registry().lock() {
        g.insert(name.to_string(), h);
    }
}
pub fn unregister_handle(name: &str) {
    if let Ok(mut g) = registry().lock() {
        g.remove(name);
    }
}
pub fn get_handle(name: &str) -> Option<Arc<TcpHandle>> {
    registry().lock().ok()?.get(name).cloned()
}
pub fn clear_handles() {
    if let Ok(mut g) = registry().lock() {
        g.clear();
    }
}

// ─────────────────────────────────────────────────────────────────────
// Executor
// ─────────────────────────────────────────────────────────────────────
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
    /// Активные соединения, разделяемые между accept-loop / stop.
    /// Ключ — монотонный conn_id. Клон сокета нужен только для `shutdown()`.
    conns: Arc<Mutex<HashMap<u64, TcpStream>>>,
    next_conn_id: Arc<AtomicU64>,
}

impl TcpExecutor {
    pub fn new(
        name: String,
        token: CapabilityToken,
        config: TcpConfig,
        sender: PluginSender,
        runtime: Handle,
    ) -> Self {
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
            conns: Arc::new(Mutex::new(HashMap::new())),
            next_conn_id: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }
}

impl Executor for TcpExecutor {
    fn start(&mut self) -> Result<(), PluginError> {
        if self.running.load(Ordering::SeqCst) {
            return Ok(());
        }
        self.config.emit_warnings();

        let listener = TcpListener::bind(&self.config.bind_addr).map_err(|e| {
            PluginError::InitError(format!("bind '{}': {}", self.config.bind_addr, e))
        })?;
        listener
            .set_nonblocking(true)
            .map_err(|e| PluginError::InitError(format!("set_nonblocking: {}", e)))?;

        let handle = Arc::new(TcpHandle {
            name: self.name.clone(),
            stats: self.stats.clone(),
        });
        register_handle(&self.name, handle);

        let listener_for_thread = listener.try_clone().map_err(|e| {
            PluginError::InitError(format!("try_clone listener: {}", e))
        })?;
        if let Ok(mut g) = self.listener.lock() {
            *g = Some(listener);
        }

        let shutdown_flag = Arc::new(AtomicBool::new(false));

        let name_t = self.name.clone();
        let config_t = Arc::new(self.config.clone());
        let sender_t = self.sender.clone();
        let running_t = self.running.clone();
        let shutdown_t = shutdown_flag.clone();
        let stats_t = self.stats.clone();
        let conns_t = self.conns.clone();
        let next_id_t = self.next_conn_id.clone();

        let token_: CapabilityToken = self.token;
        let task = self.runtime.spawn_blocking(move || {
            accept_loop_blocking(
                name_t,
                token_,
                config_t,
                listener_for_thread,
                shutdown_t,
                sender_t,
                running_t,
                stats_t,
                conns_t,
                next_id_t,
            );
        });

        if let Ok(mut g) = self.shutdown.lock() {
            *g = Some(shutdown_flag);
        }
        if let Ok(mut g) = self.task.lock() {
            *g = Some(task);
        }
        self.running.store(true, Ordering::SeqCst);
        Ok(())
    }

    fn stop(&mut self) -> Result<(), PluginError> {
        let was_running = self.running.swap(false, Ordering::SeqCst);
        if !was_running {
            return Ok(());
        }

        // 1) Listener — drop, чтобы accept() (nonblocking) увидел ошибку и вышел.
        if let Ok(mut g) = self.listener.lock() {
            g.take();
        }

        // 2) Все активные соединения — shutdown(), чтобы прервать блокирующий read().
        if let Ok(mut g) = self.conns.lock() {
            let old: HashMap<u64, TcpStream> = std::mem::take(&mut *g);
            drop(g);
            for (_id, s) in old {
                let _ = s.shutdown(Shutdown::Both);
            }
        }

        // 3) Флаг shutdown — для accept-loop и handle_conn.
        if let Ok(g) = self.shutdown.lock() {
            if let Some(f) = g.as_ref() {
                f.store(true, Ordering::SeqCst);
            }
        }

        unregister_handle(&self.name);

        // 4) Detach JoinHandle — задача завершится сама после drop(listener) + флаг.
        if let Ok(mut g) = self.task.lock() {
            g.take();
        }
        if let Ok(mut g) = self.shutdown.lock() {
            g.take();
        }

        info!(connector = %self.name, "TCP executor stopped");
        Ok(())
    }

    fn update(&mut self, _i: &ConnectorInstance) -> Result<(), PluginError> {
        Ok(())
    }

    fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }
}

impl Drop for TcpExecutor {
    fn drop(&mut self) {
        if self.running.load(Ordering::SeqCst) {
            let _ = self.stop();
        }
    }
}

// ─────────────────────────────────────────────────────────────────────
// Accept loop (блокирующий, в spawn_blocking)
// ─────────────────────────────────────────────────────────────────────
const POLL_TICK: Duration = Duration::from_millis(200);
const SLOW_ACCEPT_THRESHOLD: Duration = Duration::from_millis(20);
const SLOW_SEND_THRESHOLD: Duration = Duration::from_millis(1);
const SLOW_LUA_WAIT_THRESHOLD: Duration = Duration::from_millis(10);

#[allow(clippy::too_many_arguments)]
fn accept_loop_blocking(
    name: String,
    token: CapabilityToken,
    config: Arc<TcpConfig>,
    listener: TcpListener,
    shutdown: Arc<AtomicBool>,
    sender: PluginSender,
    running: Arc<AtomicBool>,
    stats: Arc<TcpStats>,
    conns: Arc<Mutex<HashMap<u64, TcpStream>>>,
    next_conn_id: Arc<AtomicU64>,
) {
    loop {
        if shutdown.load(Ordering::SeqCst) {
            break;
        }

        let t0 = std::time::Instant::now();
        let accept_result = listener.accept();
        let accept_dt = t0.elapsed();

        match accept_result {
            Ok((stream, peer)) => {
                if accept_dt > SLOW_ACCEPT_THRESHOLD {
                    stats.slow_accepts.fetch_add(1, Ordering::Relaxed);
                    stats
                        .slow_accept_ns
                        .fetch_add(accept_dt.as_nanos() as u64, Ordering::Relaxed);
                    warn!(connector = %name, "slow accept: {:?}", accept_dt);
                }

                stats.total_connections.fetch_add(1, Ordering::SeqCst);
                stats.active_connections.fetch_add(1, Ordering::SeqCst);

                let _ = stream.set_nodelay(true);

                let conn_id = next_conn_id.fetch_add(1, Ordering::Relaxed);
                if let Ok(mut g) = conns.lock() {
                    match stream.try_clone() {
                        Ok(c) => {
                            g.insert(conn_id, c);
                        }
                        Err(e) => {
                            warn!(
                                connector = %name,
                                peer = %peer,
                                "try_clone for tracking failed: {}", e
                            );
                        }
                    }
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
                        handle_conn(
                            name_c,
                            token,
                            config_c,
                            stream,
                            peer,
                            shutdown_c,
                            sender_c,
                            stats_c,
                            conns_c,
                            conn_id,
                        );
                    })
                    .ok();
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                // Штатное состояние неблокирующего accept: нет новых клиентов.
                std::thread::sleep(POLL_TICK);
            }
            Err(e) => {
                if shutdown.load(Ordering::SeqCst) {
                    break;
                }
                warn!(connector = %name, "accept error: {}", e);
                std::thread::sleep(POLL_TICK);
            }
        }
    }

    running.store(false, Ordering::SeqCst);
}

// ─────────────────────────────────────────────────────────────────────
// Connection handler: ЖДЁМ ответ от ядра, прежде чем отвечать клиенту
// ─────────────────────────────────────────────────────────────────────
#[allow(clippy::too_many_arguments)]
fn handle_conn(
    name: String,
    token: CapabilityToken,
    config: Arc<TcpConfig>,
    mut stream: TcpStream,
    peer: SocketAddr,
    shutdown: Arc<AtomicBool>,
    sender: PluginSender,
    stats: Arc<TcpStats>,
    conns: Arc<Mutex<HashMap<u64, TcpStream>>>,
    conn_id: u64,
) {
    let _ = stream.set_read_timeout(None);
    let _ = stream.set_nodelay(true);

    let peer_str = peer.to_string();
    let mut buf: Vec<u8> = Vec::with_capacity(4096);
    let mut rb = [0u8; 4096];

    'outer: loop {
        if shutdown.load(Ordering::SeqCst) {
            break;
        }

        match stream.read(&mut rb) {
            Ok(0) => break,
            Ok(n) => {
                buf.extend_from_slice(&rb[..n]);
                while let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                    let line: Vec<u8> = buf.drain(..=pos).collect();
                    let s = String::from_utf8_lossy(&line);
                    let t = s.trim_end_matches(['\r', '\n']);
                    if t.is_empty() {
                        continue;
                    }

                    if (t.len() as u64) > config.max_line_len {
                        warn!(peer = %peer, len = t.len(), "line too long");
                        if let Err(e) = stream.write_all(b"ERR: too long\n") {
                            error!(connector = %name, peer = %peer, "write err: {}", e);
                            break 'outer;
                        }
                        let _ = stream.flush();
                        continue;
                    }

                    stats.total_lines.fetch_add(1, Ordering::SeqCst);

                    // 1) Отправляем задание ядру.
                    let (tx, rx) = oneshot::channel::<Result<serde_json::Value, String>>();
                    let req = PluginRequest::ExecuteLua {
                        script_name: config.lua_script.clone(),
                        args: json!({ "line": t, "peer": &peer_str }),
                        respond_to: tx,
                        token: token,
                    };

                    let t_send = std::time::Instant::now();
                    let send_ok = sender.send(req).is_ok();
                    let send_dt = t_send.elapsed();

                    if send_dt > SLOW_SEND_THRESHOLD {
                        stats.send_blocked.fetch_add(1, Ordering::Relaxed);
                        stats
                            .send_blocked_ns
                            .fetch_add(send_dt.as_nanos() as u64, Ordering::Relaxed);
                    }

                    if !send_ok {
                        error!(connector = %name, peer = %peer, "sender channel closed");
                        break 'outer;
                    }

                    // 2) ЖДЁМ ответа от ядра (не fire-and-forget!).
                    let t_wait = std::time::Instant::now();
                    let wait_result = rx.blocking_recv();
                    let wait_dt = t_wait.elapsed();

                    if wait_dt > SLOW_LUA_WAIT_THRESHOLD {
                        stats.lua_wait_blocked.fetch_add(1, Ordering::Relaxed);
                        stats
                            .lua_wait_ns
                            .fetch_add(wait_dt.as_nanos() as u64, Ordering::Relaxed);
                    }

                    // 3) Отвечаем клиенту в зависимости от результата Lua.
                    match wait_result {
                        Ok(Ok(_value)) => {
                            // Lua вернул Ok — клиенту OK.
                            if let Err(e) = stream.write_all(b"OK\n") {
                                error!(connector = %name, peer = %peer, "write OK: {}", e);
                                break 'outer;
                            }
                            let _ = stream.flush();
                        }
                        Ok(Err(script_error)) => {
                            // Lua вернул Err — клиенту ERR, лог, учёт.
                            error!(connector = %name, peer = %peer, "Lua error: {}", script_error);
                            stats.lua_errors.fetch_add(1, Ordering::SeqCst);
                            stats.set_last_error(script_error.clone());

                            let resp = format!("ERR: {}\n", script_error);
                            if let Err(e) = stream.write_all(resp.as_bytes()) {
                                error!(connector = %name, peer = %peer, "write ERR: {}", e);
                                break 'outer;
                            }
                            let _ = stream.flush();

                            if matches!(config.on_script_error, OnScriptError::Stop) {
                                info!(
                                    connector = %name,
                                    peer = %peer,
                                    "on_script_error=stop: closing connection"
                                );
                                break 'outer;
                            }
                        }
                        Err(_) => {
                            // respond_to отменён — ядро останавливается.
                            error!(connector = %name, peer = %peer, "Lua response channel closed");
                            let _ = stream.write_all(b"ERR: closed\n");
                            let _ = stream.flush();
                            break 'outer;
                        }
                    }
                }
            }
            Err(e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut =>
            {
                continue;
            }
            Err(e) => {
                if shutdown.load(Ordering::SeqCst) {
                    break;
                }
                warn!(peer = %peer, "read: {}", e);
                break;
            }
        }
    }

    // Точечное удаление своего клона (не clear всего списка).
    if let Ok(mut g) = conns.lock() {
        g.remove(&conn_id);
    }
    stats.active_connections.fetch_sub(1, Ordering::SeqCst);
}


/*
==============================
LOAD TEST RESULTS
==============================
address: 127.0.0.1:9023
connections: 64
pipeline: 64
requested requests: 100000
attempted requests: 100000
successful responses: 100000
protocol errors: 0
I/O errors: 0
timeouts: 0
total errors: 0
elapsed: 3.259 s
throughput: 30687 rps

LATENCY
average: 119.022 ms
p50: 120.636 ms
p90: 160.455 ms
p95: 179.083 ms
p99: 240.512 ms
p99.9: 278.644 ms
*/