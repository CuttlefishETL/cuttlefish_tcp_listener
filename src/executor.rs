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

        // клон listener для accept-потока (тот же сокет); оригинал остаётся в структуре,
        // чтобы stop() мог его закрыть и прервать блокирующий accept
        let listener_for_thread = listener.try_clone().map_err(|e| {
            PluginError::InitError(format!("try_clone listener: {}", e))
        })?;

        // сохраняем оригинал в структуру ДО spawn — stop() сможет взять его и дропнуть
        if let Ok(mut g) = self.listener.lock() { *g = Some(listener); }

        let name_t = self.name.clone();
        let config_t = self.config.clone();
        let sender_t = self.sender.clone();
        let running_t = self.running.clone();
        let shutdown_t = shutdown_flag.clone();
        let stats_t = self.stats.clone();

        let token_: CapabilityToken = self.token;
        let task = self.runtime.spawn_blocking(move || {
            accept_loop_blocking(name_t, token_, config_t, listener_for_thread, shutdown_t, sender_t, running_t, stats_t);
        });

        if let Ok(mut g) = self.shutdown.lock() { *g = Some(shutdown_flag); }
        if let Ok(mut g) = self.task.lock() { *g = Some(task); }
        self.running.store(true, Ordering::SeqCst);
        Ok(())
    }

    fn stop(&mut self) -> Result<(), PluginError> {
        let was_running = self.running.swap(false, Ordering::SeqCst);
        if !was_running { return Ok(()); }

        // СНАЧАЛА закрыть listener — это прервёт блокирующий accept (WSAEINTR / "socket closed")
        if let Ok(mut g) = self.listener.lock() { g.take(); }

        // потом флаг (поток уже разбужен ошибкой accept, проверка после accept увидит его)
        if let Ok(g) = self.shutdown.lock() {
            if let Some(f) = g.as_ref() { f.store(true, Ordering::SeqCst); }
        }

        unregister_handle(&self.name);

        // дождаться выхода accept-потока, НЕ дропать handle до выхода
        let task = if let Ok(mut g) = self.task.lock() { g.take() } else { None };
        if let Some(t) = task {
            // spawn_blocking возвращает JoinHandle, который можно дождаться на текущем потоке;
            // если runtime не позволяет block_on здесь — t.block_on() не существует у JoinHandle:
            // единственный надёжный путь — не вызывать stop() из async-контекста без разрешения,
            // а если вызываем — дать потоку добежать. Для простоты: не блокируемся на handle,
            // а оставляем его жить до следующего start()/Drop; главное — listener уже закрыт,
            // accept разбужен, цикл дойдёт до shutdown-проверки и выставит running=false.
            // Если есть доступ к runtime'у — self.runtime.block_on(t) тут лучше; без него —
            // t не дропаем, а возвращаем в self.task на время выхода (см. ниже).
            if let Ok(mut g) = self.task.lock() { *g = Some(t); }
        }

        // shutdown-флаг тоже не дропаем до выхода потока — он нужен accept_loop для проверки
        // (иначе дроп Arc может уронить флаг раньше времени). Оставляем в self.shutdown.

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
) {
    loop {
        let t0 = std::time::Instant::now();

        match listener.accept() {
            Ok((stream, peer)) => {
                stats.total_connections.fetch_add(1, Ordering::SeqCst);
                stats.active_connections.fetch_add(1, Ordering::SeqCst);

                let name_c = name.clone();
                let config_c = config.clone();
                let sender_c = sender.clone();
                let shutdown_c = shutdown.clone();
                let stats_c = stats.clone();
                std::thread::Builder::new()
                    .name(format!("tcp-conn-{peer}"))
                    .spawn(move || {
                        handle_conn(name_c, token, config_c, stream, peer, shutdown_c, sender_c, stats_c);
                    })
                    .ok();

                if shutdown.load(Ordering::SeqCst) { break; }
            }
            Err(e) => {
                // сюда приходит закрытие сокета (WSAEINTR / "socket closed") после stop() —
                // выйти сразу, НЕ спать; sleep только для реальной редкой ошибки accept'а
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
) {
    let _ = stream.set_read_timeout(Some(POLL_TICK));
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

                    // rx намеренно не дропаем здесь — oneshot приёмник остаётся жить до конца
                    // функции; это не блокирует (никто не читает), а дроп в 'outer-брейке/конце.
                    let _ = rx;
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock
                || e.kind() == std::io::ErrorKind::TimedOut => continue,
            Err(e) => { warn!(peer = %peer, "read: {}", e); break; }
        }
    }
    stats.active_connections.fetch_sub(1, Ordering::SeqCst);
}