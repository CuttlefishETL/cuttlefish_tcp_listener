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
use tokio::sync::{oneshot, Semaphore};
use tokio::task::JoinHandle;
use tracing::{error, info, warn};

use crate::config::{OnScriptError, TcpConfig};

// ─────────────────────────────────────────────────────────────────────
// Константы
// ─────────────────────────────────────────────────────────────────────
const POLL_TICK: Duration = Duration::from_millis(200);
const SLOW_ACCEPT_THRESHOLD: Duration = Duration::from_millis(20);
const SLOW_LUA_WAIT_THRESHOLD: Duration = Duration::from_millis(10);
const STOP_JOIN_TIMEOUT: Duration = Duration::from_secs(5);
const REJECT_WRITE_TIMEOUT: Duration = Duration::from_millis(1_000);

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

    // Диагностика задержек.
    pub slow_accepts: AtomicU64,
    pub slow_accept_ns: AtomicU64,
    /// legacy: `UnboundedSender` не блокируется, поле остаётся для
    /// совместимости с уже написанным `handle_stats` в lib.rs.
    pub send_blocked: AtomicU64,
    pub send_blocked_ns: AtomicU64,
    pub lua_wait_blocked: AtomicU64,
    pub lua_wait_ns: AtomicU64,

    // P1: состояния kernel.
    /// `send()` вернул Err — канал закрыт (kernel остановлен).
    pub kernel_closed: AtomicU64,
    /// `respond_to` не пришёл за `kernel_response_timeout_ms`.
    pub kernel_timeout: AtomicU64,

    // Фиксы A/B: учёт потерь.
    pub lost_lines: AtomicU64,
    pub lost_lines_bytes: AtomicU64,
    pub recovered_on_eof: AtomicU64,
    pub disconnects_total: AtomicU64,
    pub last_disconnect_reason: Mutex<Option<String>>,

    // P0.
    pub connections_rejected: AtomicU64,

}

impl TcpStats {
    fn set_last_error(&self, message: String) {
        if let Ok(mut g) = self.last_error.lock() {
            *g = Some(message);
        }
    }
    fn set_last_disconnect(&self, reason: String) {
        if let Ok(mut g) = self.last_disconnect_reason.lock() {
            *g = Some(reason);
        }
    }
    fn record_lost_line(&self, bytes: usize) {
        self.lost_lines.fetch_add(1, Ordering::Relaxed);
        self.lost_lines_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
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
    /// Активные соединения. Клон сокета нужен только для shutdown().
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

        // P0: лимит одновременных коннектов.
        let conn_semaphore: Arc<Semaphore> =
            Arc::new(Semaphore::new(self.config.max_connections as usize));

        let shutdown_flag = Arc::new(AtomicBool::new(false));

        let name_t = self.name.clone();
        let config_t = Arc::new(self.config.clone());
        let sender_t = self.sender.clone();
        let running_t = self.running.clone();
        let shutdown_t = shutdown_flag.clone();
        let stats_t = self.stats.clone();
        let conns_t = self.conns.clone();
        let next_id_t = self.next_conn_id.clone();
        let runtime_t = self.runtime.clone();

        let token_: CapabilityToken = self.token;
        let semaphore_t = conn_semaphore;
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
                semaphore_t,
                runtime_t,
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

        // 1) Drop listener — accept() увидит ошибку.
        if let Ok(mut g) = self.listener.lock() {
            g.take();
        }

        // 2) Разбудить активные conn: shutdown() прерывает read().
        if let Ok(mut g) = self.conns.lock() {
            let old: HashMap<u64, TcpStream> = std::mem::take(&mut *g);
            drop(g);
            for (_id, s) in old {
                let _ = s.shutdown(Shutdown::Both);
            }
        }

        // 3) Флаг shutdown.
        if let Ok(g) = self.shutdown.lock() {
            if let Some(f) = g.as_ref() {
                f.store(true, Ordering::SeqCst);
            }
        }

        unregister_handle(&self.name);

        // 4) Дождаться accept-loop с таймаутом — чтобы после stop()
        //    DLL можно было безопасно выгружать.
        let task_opt = self.task.lock().ok().and_then(|mut g| g.take());
        if let Some(task) = task_opt {
            let rt = self.runtime.clone();
            let name = self.name.clone();
            if tokio::runtime::Handle::try_current().is_ok() {
                // Мы внутри async-контекста: block_on нельзя — спавним waiter.
                rt.spawn(async move {
                    match tokio::time::timeout(STOP_JOIN_TIMEOUT, task).await {
                        Ok(Ok(())) => info!(connector = %name, "accept loop joined"),
                        Ok(Err(e)) => warn!(connector = %name, "accept loop error: {}", e),
                        Err(_) => warn!(
                            connector = %name,
                            "accept loop did not finish in {:?}; detaching",
                            STOP_JOIN_TIMEOUT
                        ),
                    }
                });
            } else {
                match rt.block_on(tokio::time::timeout(STOP_JOIN_TIMEOUT, task)) {
                    Ok(Ok(())) => info!(connector = %name, "accept loop joined"),
                    Ok(Err(e)) => warn!(connector = %name, "accept loop error: {}", e),
                    Err(_) => warn!(
                        connector = %name,
                        "accept loop did not finish in {:?}; detaching",
                        STOP_JOIN_TIMEOUT
                    ),
                }
            }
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
// ProcessOutcome
// ─────────────────────────────────────────────────────────────────────
enum ProcessOutcome {
    /// Lua вернул Ok — код в SQLite.
    Ok,
    /// Lua вернул Err — код НЕ в SQLite.
    LuaError(String),
    /// `send()` вернул Err — kernel закрыт (штатный shutdown).
    KernelClosed,
    /// `respond_to` дропнут без ответа (kernel отменил задачу).
    ChannelClosed,
    /// Не дождались ответа за `kernel_response_timeout_ms`.
    /// Запрос УЖЕ в очереди kernel — повтор клиента = риск дубля.
    KernelTimeout,
}

/// Отправить строку в kernel, дождаться ответа с таймаутом.
/// НЕ пишет ответ клиенту — это делает вызывающий.
///
/// `PluginSender = UnboundedSender`, поэтому `send()` не блокируется
/// и не сигнализирует о перегрузке. Единственный предохранитель —
/// таймаут на `respond_to`.
/// Отправить строку в kernel, дождаться ответа.
/// НЕ пишет ответ клиенту — это делает вызывающий.
///
/// ВАЖНО: НЕ используем `runtime.block_on(...)` из conn-потока —
/// на cuttlefish runtime (вероятно `current_thread` или без `enable_time`)
/// это сериализует все 64+ conn-потоков через driver-lock, а зависший
/// `tokio::time::timeout` держит lock навсегда → total deadlock.
///
/// - `kernel_response_timeout_ms = 0` (default): `rx.blocking_recv()`,
///   без runtime, без overhead, как до P1-патча.
/// - `kernel_response_timeout_ms > 0`: opt-in timeout через
///   `spawn_blocking + std::sync::mpsc::recv_timeout`.
fn send_line_and_wait(
    line: &str,
    peer_str: &str,
    config: &TcpConfig,
    sender: &PluginSender,
    token: CapabilityToken,
    stats: &TcpStats,
    runtime: &Handle,
) -> ProcessOutcome {
    let (tx, rx) = oneshot::channel::<Result<serde_json::Value, String>>();
    let req = PluginRequest::ExecuteLua {
        script_name: config.lua_script.clone(),
        args: json!({ "line": line, "peer": peer_str }),
        respond_to: tx,
        token,
    };

    // UnboundedSender::send не блокируется; Err — только если канал закрыт.
    if sender.send(req).is_err() {
        stats.kernel_closed.fetch_add(1, Ordering::Relaxed);
        stats.set_last_error("kernel channel closed (send failed)".to_string());
        return ProcessOutcome::KernelClosed;
    }

    let t_wait = std::time::Instant::now();
    let timeout_ms = config.kernel_response_timeout_ms;

    // ── FAST PATH: no timeout, no runtime interaction ───────────────
    // Это дефолт. `oneshot::Receiver::blocking_recv()` блокирует
    // только текущий std-поток, ничего не берёт у runtime.
    if timeout_ms == 0 {
        let wait_result = rx.blocking_recv();
        let dt = t_wait.elapsed();
        if dt > SLOW_LUA_WAIT_THRESHOLD {
            stats.lua_wait_blocked.fetch_add(1, Ordering::Relaxed);
            stats
                .lua_wait_ns
                .fetch_add(dt.as_nanos() as u64, Ordering::Relaxed);
        }
        return match wait_result {
            Ok(Ok(_value)) => ProcessOutcome::Ok,
            Ok(Err(script_error)) => ProcessOutcome::LuaError(script_error),
            Err(_) => ProcessOutcome::ChannelClosed,
        };
    }

    // ── OPT-IN TIMEOUT: spawn_blocking + std::mpsc::recv_timeout ────
    // `spawn_blocking` уходит в отдельный blocking-pool runtime,
    // НЕ в driver. `recv_timeout` — std-примитив, runtime не трогает.
    let (done_tx, done_rx) = std::sync::mpsc::channel::<
        Result<Result<serde_json::Value, String>, oneshot::error::RecvError>,
    >();

    // Если runtime уже shutdown — таска не запустится, done_tx дропнется,
    // recv_timeout ниже вернёт Disconnected → KernelClosed. Явная проверка
    // не нужна: spawn_blocking всегда возвращает JoinHandle, не Result.
    //
    // JoinHandle не сохраняем: таска сама завершится, когда:
    //   - kernel ответит (send в done_tx вернёт Err, т.к. done_rx дропнут), либо
    //   - kernel закроет respond_to (blocking_recv вернёт Err), либо
    //   - runtime окончательно остановится.
    let _blocking_task = runtime.spawn_blocking(move || {
        let r = rx.blocking_recv();
        let _ = done_tx.send(r);
    });

    let wait_result = done_rx.recv_timeout(Duration::from_millis(timeout_ms));
    let dt = t_wait.elapsed();

    if dt > SLOW_LUA_WAIT_THRESHOLD {
        stats.lua_wait_blocked.fetch_add(1, Ordering::Relaxed);
        stats
            .lua_wait_ns
            .fetch_add(dt.as_nanos() as u64, Ordering::Relaxed);
    }

    match wait_result {
        Ok(Ok(Ok(_value))) => ProcessOutcome::Ok,
        Ok(Ok(Err(script_error))) => ProcessOutcome::LuaError(script_error),
        Ok(Err(_recv_error)) => ProcessOutcome::ChannelClosed,
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            // Blocking-таска продолжает висеть в пуле, но её результат
            // никому не нужен (done_rx дропнут) — send() на её стороне
            // просто вернёт Err и таска завершится.
            stats.kernel_timeout.fetch_add(1, Ordering::Relaxed);
            stats.set_last_error(format!("kernel timeout after {}ms", timeout_ms));
            ProcessOutcome::KernelTimeout
        }
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            // Blocking-таска упала или была отменена до отправки результата.
            // Считаем как kernel closed — канал между нами и kernel порвался.
            stats.kernel_closed.fetch_add(1, Ordering::Relaxed);
            ProcessOutcome::KernelClosed
        }
    }
}

// ─────────────────────────────────────────────────────────────────────
// DisconnectReason
// ─────────────────────────────────────────────────────────────────────
#[derive(Debug)]
enum DisconnectReason {
    PeerClosedEof,
    IdleTimeout,
    ReadError(String),
    WriteError(String),
    LuaStop(String),
    KernelClosed,
    Shutdown,
}

impl DisconnectReason {
    fn as_str(&self) -> String {
        match self {
            DisconnectReason::PeerClosedEof => "peer_closed_eof".to_string(),
            DisconnectReason::IdleTimeout => "idle_timeout".to_string(),
            DisconnectReason::ReadError(e) => format!("read_error: {}", e),
            DisconnectReason::WriteError(e) => format!("write_error: {}", e),
            DisconnectReason::LuaStop(e) => format!("lua_stop: {}", e),
            DisconnectReason::KernelClosed => "kernel_closed".to_string(),
            DisconnectReason::Shutdown => "shutdown".to_string(),
        }
    }
}

// ─────────────────────────────────────────────────────────────────────
// Accept loop (блокирующий, в spawn_blocking)
// ─────────────────────────────────────────────────────────────────────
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
    semaphore: Arc<Semaphore>,
    runtime: Handle,
) {
    loop {
        if shutdown.load(Ordering::SeqCst) {
            break;
        }

        let t0 = std::time::Instant::now();
        let accept_result = listener.accept();
        let accept_dt = t0.elapsed();

        match accept_result {
            Ok((mut stream, peer)) => {
                if accept_dt > SLOW_ACCEPT_THRESHOLD {
                    stats.slow_accepts.fetch_add(1, Ordering::Relaxed);
                    stats
                        .slow_accept_ns
                        .fetch_add(accept_dt.as_nanos() as u64, Ordering::Relaxed);
                    warn!(connector = %name, "slow accept: {:?}", accept_dt);
                }

                // P0: Semaphore — не более max_connections одновременно.
                let permit = match semaphore.clone().try_acquire_owned() {
                    Ok(p) => p,
                    Err(_) => {
                        stats.connections_rejected.fetch_add(1, Ordering::Relaxed);
                        warn!(
                            connector = %name, peer = %peer,
                            max_connections = config.max_connections,
                            "connection rejected: limit reached"
                        );
                        // Сокет унаследовал nonblocking от listener —
                        // снимаем, чтобы write_all не упал WouldBlock.
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_write_timeout(Some(REJECT_WRITE_TIMEOUT));
                        let _ = stream.write_all(b"ERR: too many connections\n");
                        let _ = stream.flush();
                        let _ = stream.shutdown(Shutdown::Both);
                        continue;
                    }
                };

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
                                connector = %name, peer = %peer,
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
                let runtime_c = runtime.clone();

                let spawn_res = std::thread::Builder::new()
                    .name(format!("tcp-conn-{peer}"))
                    .spawn(move || {
                        // permit держится весь поток conn; дропается при
                        // выходе, освобождая слот в Semaphore.
                        let _permit = permit;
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
                            runtime_c,
                        );
                    });

                if let Err(e) = spawn_res {
                    warn!(
                        connector = %name, peer = %peer,
                        "thread spawn failed: {}", e
                    );
                    stats.active_connections.fetch_sub(1, Ordering::SeqCst);
                    if let Ok(mut g) = conns.lock() {
                        g.remove(&conn_id);
                    }
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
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
// Connection handler
// ─────────────────────────────────────────────────────────────────────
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
    runtime: Handle,
) {
    let idle_enabled = config.idle_timeout_ms > 0;
    if idle_enabled {
        let _ = stream.set_read_timeout(Some(Duration::from_millis(config.idle_timeout_ms)));
    } else {
        let _ = stream.set_read_timeout(None);
    }
    let _ = stream.set_nodelay(true);

    let peer_str = peer.to_string();
    let mut buf: Vec<u8> = Vec::with_capacity(4096);
    let mut rb = [0u8; 4096];

    let disconnect_reason = 'outer: loop {
        if shutdown.load(Ordering::SeqCst) {
            break DisconnectReason::Shutdown;
        }

        match stream.read(&mut rb) {
            Ok(0) => {
                // ─────────────────────────────────────────────────────
                // ФИКС A: EOF. Дослать остаток buf как последнюю строку.
                // Типично для trigger-mode камер: "CODE" + close.
                // ─────────────────────────────────────────────────────
                if !buf.is_empty() {
                    let leftover: Vec<u8> = std::mem::take(&mut buf);
                    let s = String::from_utf8_lossy(&leftover);
                    let t = s.trim_end_matches(['\r', '\n']).trim();

                    if !t.is_empty() {
                        if (t.len() as u64) > config.max_line_len {
                            warn!(
                                connector = %name, peer = %peer, len = t.len(),
                                "final line on EOF too long, dropped"
                            );
                            stats.record_lost_line(t.len());
                        } else {
                            stats.total_lines.fetch_add(1, Ordering::SeqCst);
                            stats.recovered_on_eof.fetch_add(1, Ordering::Relaxed);
                            info!(
                                connector = %name, peer = %peer, line_len = t.len(),
                                "processing final line on EOF (trigger mode)"
                            );

                            match send_line_and_wait(
                                t, &peer_str, &config, &sender, token, &stats, &runtime,
                            ) {
                                ProcessOutcome::Ok => {
                                    let _ = stream.write_all(b"OK\n");
                                    let _ = stream.flush();
                                    info!(
                                        connector = %name, peer = %peer,
                                        "final line on EOF persisted"
                                    );
                                }
                                ProcessOutcome::LuaError(se) => {
                                    error!(
                                        connector = %name, peer = %peer,
                                        "Lua error on final EOF line: {}", se
                                    );
                                    stats.lua_errors.fetch_add(1, Ordering::SeqCst);
                                    stats.set_last_error(format!(
                                        "EOF final line Lua error: {}", se
                                    ));
                                    let resp = format!("ERR: {}\n", se);
                                    let _ = stream.write_all(resp.as_bytes());
                                    let _ = stream.flush();
                                    if matches!(config.on_script_error, OnScriptError::Stop) {
                                        break DisconnectReason::LuaStop(se);
                                    }
                                }
                                ProcessOutcome::KernelClosed => {
                                    error!(
                                        connector = %name, peer = %peer,
                                        "EOF: kernel closed, line LOST: {:?}", t
                                    );
                                    stats.record_lost_line(t.len());
                                    stats.set_last_error(format!(
                                        "EOF: kernel closed, line lost: {:?}", t
                                    ));
                                    let _ = stream.write_all(b"ERR: kernel closed\n");
                                    let _ = stream.flush();
                                    break DisconnectReason::KernelClosed;
                                }
                                ProcessOutcome::ChannelClosed => {
                                    error!(
                                        connector = %name, peer = %peer,
                                        "EOF: channel closed, line unconfirmed: {:?}", t
                                    );
                                    stats.record_lost_line(t.len());
                                    stats.set_last_error(format!(
                                        "EOF: channel closed, line unconfirmed: {:?}", t
                                    ));
                                }
                                ProcessOutcome::KernelTimeout => {
                                    error!(
                                        connector = %name, peer = %peer,
                                        "EOF: kernel timeout, line unconfirmed: {:?}", t
                                    );
                                    stats.record_lost_line(t.len());
                                    stats.set_last_error(format!(
                                        "EOF: kernel timeout, line unconfirmed: {:?}", t
                                    ));
                                    let _ = stream.write_all(b"ERR: kernel timeout\n");
                                    let _ = stream.flush();
                                }
                            }
                        }
                    }
                }
                break DisconnectReason::PeerClosedEof;
            }

            Ok(n) => {
                buf.extend_from_slice(&rb[..n]);

                // Guard против неограниченного роста buf без \n.
                let hard_limit = config.max_line_len.saturating_mul(2);
                if buf.len() as u64 > hard_limit && !buf.contains(&b'\n') {
                    warn!(
                        connector = %name, peer = %peer,
                        buf_len = buf.len(),
                        max_line_len = config.max_line_len,
                        "buffer overrun without newline, closing connection"
                    );
                    stats.record_lost_line(buf.len());
                    let _ = stream.write_all(b"ERR: no terminator, buffer overrun\n");
                    let _ = stream.flush();
                    break 'outer DisconnectReason::ReadError("buffer overrun".to_string());
                }

                while let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                    let line: Vec<u8> = buf.drain(..=pos).collect();
                    let s = String::from_utf8_lossy(&line);
                    let t = s.trim_end_matches(['\r', '\n']).trim();

                    if t.is_empty() {
                        continue;
                    }

                    if (t.len() as u64) > config.max_line_len {
                        warn!(
                            connector = %name, peer = %peer,
                            len = t.len(), "line too long"
                        );
                        if let Err(e) = stream.write_all(b"ERR: too long\n") {
                            break 'outer DisconnectReason::WriteError(e.to_string());
                        }
                        let _ = stream.flush();
                        stats.record_lost_line(t.len());
                        continue;
                    }

                    stats.total_lines.fetch_add(1, Ordering::SeqCst);

                    match send_line_and_wait(
                        t, &peer_str, &config, &sender, token, &stats, &runtime,
                    ) {
                        ProcessOutcome::Ok => {
                            if let Err(e) = stream.write_all(b"OK\n") {
                                break 'outer DisconnectReason::WriteError(e.to_string());
                            }
                            let _ = stream.flush();
                        }
                        ProcessOutcome::LuaError(script_error) => {
                            error!(
                                connector = %name, peer = %peer,
                                "Lua error: {}", script_error
                            );
                            stats.lua_errors.fetch_add(1, Ordering::SeqCst);
                            stats.set_last_error(script_error.clone());

                            let resp = format!("ERR: {}\n", script_error);
                            if let Err(e) = stream.write_all(resp.as_bytes()) {
                                break 'outer DisconnectReason::WriteError(e.to_string());
                            }
                            let _ = stream.flush();

                            if matches!(config.on_script_error, OnScriptError::Stop) {
                                // Остаток buf получает явный ERR, но в Lua не идёт.
                                while let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                                    let rest: Vec<u8> = buf.drain(..=pos).collect();
                                    let rs = String::from_utf8_lossy(&rest);
                                    let rt = rs.trim_end_matches(['\r', '\n']).trim();
                                    if rt.is_empty() {
                                        continue;
                                    }
                                    stats.record_lost_line(rt.len());
                                    let _ = stream.write_all(b"ERR: connection stopping\n");
                                }
                                let _ = stream.flush();
                                break 'outer DisconnectReason::LuaStop(script_error);
                            }
                        }
                        ProcessOutcome::KernelClosed => {
                            error!(
                                connector = %name, peer = %peer,
                                "kernel closed, line LOST: {:?}", t
                            );
                            stats.record_lost_line(t.len());
                            stats.set_last_error(format!(
                                "kernel closed, line lost: {:?}", t
                            ));
                            let _ = stream.write_all(b"ERR: kernel closed\n");
                            let _ = stream.flush();
                            break 'outer DisconnectReason::KernelClosed;
                        }
                        ProcessOutcome::ChannelClosed => {
                            error!(
                                connector = %name, peer = %peer,
                                "kernel channel closed, line unconfirmed: {:?}", t
                            );
                            stats.record_lost_line(t.len());
                            stats.set_last_error(format!(
                                "channel closed, line unconfirmed: {:?}", t
                            ));
                            let _ = stream.write_all(b"ERR: closed\n");
                            let _ = stream.flush();
                            break 'outer DisconnectReason::KernelClosed;
                        }
                        ProcessOutcome::KernelTimeout => {
                            // Запрос уже в очереди kernel. Соединение НЕ закрываем:
                            // клиент получит явный ответ и решит — повторять
                            // (риск дубля) или слать следующую строку.
                            warn!(
                                connector = %name, peer = %peer,
                                timeout_ms = config.kernel_response_timeout_ms,
                                "kernel response timeout; line unconfirmed: {:?}", t
                            );
                            stats.record_lost_line(t.len());
                            stats.set_last_error(format!(
                                "kernel timeout, line unconfirmed: {:?}", t
                            ));
                            if let Err(e) = stream.write_all(b"ERR: kernel timeout\n") {
                                break 'outer DisconnectReason::WriteError(e.to_string());
                            }
                            let _ = stream.flush();
                            // continue — читаем следующую строку.
                        }
                    }
                }
            }

            Err(e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut =>
            {
                if idle_enabled && e.kind() == std::io::ErrorKind::TimedOut {
                    // Idle timeout: если buf что-то содержит — пытаемся
                    // сохранить как последнюю строку.
                    if !buf.is_empty() {
                        let leftover: Vec<u8> = std::mem::take(&mut buf);
                        let s = String::from_utf8_lossy(&leftover);
                        let t = s.trim_end_matches(['\r', '\n']).trim();
                        if !t.is_empty() {
                            if (t.len() as u64) > config.max_line_len {
                                stats.record_lost_line(t.len());
                            } else {
                                stats.total_lines.fetch_add(1, Ordering::SeqCst);
                                stats.recovered_on_eof.fetch_add(1, Ordering::Relaxed);
                                info!(
                                    connector = %name, peer = %peer,
                                    "processing final line on idle timeout"
                                );
                                match send_line_and_wait(
                                    t, &peer_str, &config, &sender, token, &stats, &runtime,
                                ) {
                                    ProcessOutcome::Ok => {
                                        let _ = stream.write_all(b"OK\n");
                                        let _ = stream.flush();
                                    }
                                    ProcessOutcome::LuaError(se) => {
                                        stats.lua_errors.fetch_add(1, Ordering::SeqCst);
                                        stats.set_last_error(format!(
                                            "idle timeout final Lua error: {}", se
                                        ));
                                        let resp = format!("ERR: {}\n", se);
                                        let _ = stream.write_all(resp.as_bytes());
                                        let _ = stream.flush();
                                    }
                                    ProcessOutcome::KernelClosed => {
                                        error!(
                                            connector = %name, peer = %peer,
                                            "idle timeout: kernel closed, line LOST: {:?}", t
                                        );
                                        stats.record_lost_line(t.len());
                                        stats.set_last_error(format!(
                                            "idle timeout: kernel closed, line lost: {:?}", t
                                        ));
                                    }
                                    ProcessOutcome::ChannelClosed => {
                                        stats.record_lost_line(t.len());
                                        stats.set_last_error(format!(
                                            "idle timeout: channel closed, line unconfirmed: {:?}", t
                                        ));
                                    }
                                    ProcessOutcome::KernelTimeout => {
                                        stats.record_lost_line(t.len());
                                        stats.set_last_error(format!(
                                            "idle timeout: kernel timeout, line unconfirmed: {:?}", t
                                        ));
                                        let _ = stream.write_all(b"ERR: kernel timeout\n");
                                        let _ = stream.flush();
                                    }
                                }
                            }
                        }
                    }
                    break DisconnectReason::IdleTimeout;
                }
                continue;
            }

            Err(e) => {
                if shutdown.load(Ordering::SeqCst) {
                    break DisconnectReason::Shutdown;
                }
                warn!(connector = %name, peer = %peer, "read error: {}", e);

                // При read error пытаемся сохранить остаток buf.
                if !buf.is_empty() {
                    let leftover: Vec<u8> = std::mem::take(&mut buf);
                    let s = String::from_utf8_lossy(&leftover);
                    let t = s.trim_end_matches(['\r', '\n']).trim();

                    if !t.is_empty() {
                        if (t.len() as u64) > config.max_line_len {
                            stats.record_lost_line(t.len());
                        } else {
                            warn!(
                                connector = %name, peer = %peer,
                                "attempting to persist remainder on read error: {:?}", t
                            );
                            stats.total_lines.fetch_add(1, Ordering::SeqCst);
                            match send_line_and_wait(
                                t, &peer_str, &config, &sender, token, &stats, &runtime,
                            ) {
                                ProcessOutcome::Ok => {
                                    info!(
                                        connector = %name, peer = %peer,
                                        "remainder persisted despite read error"
                                    );
                                    stats.recovered_on_eof.fetch_add(1, Ordering::Relaxed);
                                    let _ = stream.write_all(b"OK\n");
                                    let _ = stream.flush();
                                }
                                ProcessOutcome::LuaError(se) => {
                                    stats.lua_errors.fetch_add(1, Ordering::SeqCst);
                                    stats.set_last_error(format!(
                                        "read error final Lua error: {}", se
                                    ));
                                    let resp = format!("ERR: {}\n", se);
                                    let _ = stream.write_all(resp.as_bytes());
                                    let _ = stream.flush();
                                }
                                ProcessOutcome::KernelClosed => {
                                    error!(
                                        connector = %name, peer = %peer,
                                        "read error: kernel closed, line LOST: {:?}", t
                                    );
                                    stats.record_lost_line(t.len());
                                    stats.set_last_error(format!(
                                        "read error: kernel closed, line lost: {:?}", t
                                    ));
                                }
                                ProcessOutcome::ChannelClosed => {
                                    stats.record_lost_line(t.len());
                                    stats.set_last_error(format!(
                                        "read error: channel closed, line unconfirmed: {:?}", t
                                    ));
                                }
                                ProcessOutcome::KernelTimeout => {
                                    stats.record_lost_line(t.len());
                                    stats.set_last_error(format!(
                                        "read error: kernel timeout, line unconfirmed: {:?}", t
                                    ));
                                    let _ = stream.write_all(b"ERR: kernel timeout\n");
                                    let _ = stream.flush();
                                }
                            }
                        }
                    }
                }

                break DisconnectReason::ReadError(e.to_string());
            }
        }
    };

    // Снять conn из реестра активных.
    if let Ok(mut g) = conns.lock() {
        g.remove(&conn_id);
    }
    stats.active_connections.fetch_sub(1, Ordering::SeqCst);
    stats.disconnects_total.fetch_add(1, Ordering::Relaxed);

    let reason_str = disconnect_reason.as_str();
    stats.set_last_disconnect(format!("{} (peer {})", reason_str, peer_str));
    info!(
        connector = %name, peer = %peer, reason = %reason_str,
        "camera disconnected"
    );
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
elapsed: 3.318 s
throughput: 30139 rps

LATENCY
average: 125.517 ms
p50: 123.076 ms
p90: 169.078 ms
p95: 187.423 ms
p99: 227.366 ms
p99.9: 312.713 ms
*/