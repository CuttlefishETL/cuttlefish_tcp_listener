//! Исполнитель TCP-коннектора.
//!
//! # Модель работы
//!
//! `start()` синхронно биндит `std::net::TcpListener` (чтобы ошибки
//! bind'а возвращались из `start()`, а не терялись в фоне), переводит
//! его в non-blocking, конвертирует в `tokio::net::TcpListener` и
//! запускает async accept-loop в рантайме ядра.
//!
//! На каждое принятое соединение спавнится отдельная async-задача.
//! Она читает построчно через `BufReader::read_line`, обрезает
//! `\r\n`, проверяет `max_line_len` и на каждую строку шлёт
//! `PluginRequest::ExecuteLua` через `PluginSender`. Ответ ждёт
//! `.await` на `oneshot::Receiver` — это возможно, потому что вся
//! обработка асинхронная (в отличие от Kafka, где `poll` блокирующий).
//!
//! # Остановка
//!
//! `stop()` дёргает `shutdown.set()`. Accept-loop и все connection-задачи
//! используют `tokio::select!` с `shutdown.wait()` — завершаются
//! максимум за один `POLL_TICK` (200 ms). Задача не джойнится, а
//! дропается по `JoinHandle::drop` при выходе из `stop()`.
//!
//! # Реестр handle'ов
//!
//! `TcpHandle` — тонкая обёртка над `Arc<TcpStats>`. Публикуется в
//! глобальном реестре, откуда его берёт C-ABI-объект при
//! `get_connector(name)` в Lua.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use cuttlefish::connectors::ConnectorInstance;
use cuttlefish::plugin_system::{Executor, PluginError, PluginRequest, PluginSender};
use serde_json::json;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Handle;
use tokio::sync::{oneshot, Notify};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn};

use crate::config::{OnScriptError, TcpConfig};

// =============================================================================
// SHUTDOWN SIGNAL
// =============================================================================

/// Сигнал остановки с комбинацией `AtomicBool` + `Notify`.
///
/// `Notify::notify_waiters()` не запоминает состояние: подписчик,
/// пришедший после вызова, не будет разбужен. `AtomicBool` закрывает
/// эту гонку — `wait()` сначала проверяет флаг, потом ждёт `Notify`.
struct ShutdownSignal {
    flag: AtomicBool,
    notify: Notify,
}

impl ShutdownSignal {
    fn new() -> Self {
        Self {
            flag: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }

    fn set(&self) {
        self.flag.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    fn is_set(&self) -> bool {
        self.flag.load(Ordering::SeqCst)
    }

    async fn wait(&self) {
        if self.is_set() {
            return;
        }
        self.notify.notified().await;
    }
}

// =============================================================================
// STATS
// =============================================================================

/// Счётчики, разделяемые с C-ABI-объектом `stats()`.
#[derive(Default)]
pub struct TcpStats {
    pub total_lines: AtomicU64,
    pub total_connections: AtomicU64,
    pub active_connections: AtomicU64,
    pub last_error: Mutex<Option<String>>,
}

// =============================================================================
// TCP HANDLE И РЕЕСТР
// =============================================================================

/// Тонкая обёртка над `Arc<TcpStats>`, разделяемая между
/// `TcpExecutor` и C-ABI-объектом `TcpConnector`.
pub struct TcpHandle {
    pub name: String,
    pub stats: Arc<TcpStats>,
}

static GLOBAL_TCP_HANDLES: OnceLock<Mutex<HashMap<String, Arc<TcpHandle>>>> = OnceLock::new();

fn registry() -> &'static Mutex<HashMap<String, Arc<TcpHandle>>> {
    GLOBAL_TCP_HANDLES.get_or_init(|| Mutex::new(HashMap::new()))
}

pub fn register_handle(name: &str, handle: Arc<TcpHandle>) {
    let mut guard = match registry().lock() {
        Ok(g) => g,
        Err(_) => {
            error!(connector = %name, "handle registry lock poisoned");
            return;
        }
    };
    if guard.insert(name.to_string(), handle).is_some() {
        warn!(connector = %name, "replaced existing TCP handle");
    }
}

pub fn unregister_handle(name: &str) {
    if let Ok(mut guard) = registry().lock() {
        guard.remove(name);
    }
}

pub fn get_handle(name: &str) -> Option<Arc<TcpHandle>> {
    registry().lock().ok()?.get(name).cloned()
}

pub fn list_handles() -> Vec<String> {
    let guard = match registry().lock() {
        Ok(g) => g,
        Err(_) => return Vec::new(),
    };
    let mut names: Vec<String> = guard.keys().cloned().collect();
    names.sort();
    names
}

pub fn clear_handles() {
    if let Ok(mut guard) = registry().lock() {
        let n = guard.len();
        guard.clear();
        if n > 0 {
            info!(count = n, "TCP handle registry cleared");
        }
    }
}

// =============================================================================
// TCP EXECUTOR
// =============================================================================

/// Внутренний poll-тик. Определяет максимальную задержку между
/// shutdown-сигналом и фактическим завершением accept-loop / чтения.
const POLL_TICK: Duration = Duration::from_millis(200);

pub struct TcpExecutor {
    name: String,
    config: TcpConfig,
    sender: PluginSender,
    runtime: Handle,

    shutdown: Mutex<Option<Arc<ShutdownSignal>>>,
    task: Mutex<Option<JoinHandle<()>>>,
    running: Arc<AtomicBool>,
    stats: Arc<TcpStats>,
}

impl TcpExecutor {
    pub fn new(
        name: String,
        config: TcpConfig,
        sender: PluginSender,
        runtime: Handle,
    ) -> Self {
        Self {
            name,
            config,
            sender,
            runtime,
            shutdown: Mutex::new(None),
            task: Mutex::new(None),
            running: Arc::new(AtomicBool::new(false)),
            stats: Arc::new(TcpStats::default()),
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    fn bind_listener(&self) -> Result<TcpListener, PluginError> {
        // 1) Бинд и nonblocking — синхронно, чтобы ошибки вернулись из start().
        let std_listener = std::net::TcpListener::bind(&self.config.bind_addr)
            .map_err(|e| PluginError::InitError(format!(
                "failed to bind TCP listener on '{}': {}",
                self.config.bind_addr, e
            )))?;
        std_listener.set_nonblocking(true)
            .map_err(|e| PluginError::InitError(format!(
                "failed to set nonblocking mode: {}", e
            )))?;

        // 2) Входим в контекст РАНТАЙМА ЯДРА, чтобы TcpListener::from_std
        //    мог зарегистрировать fd в его реакторе.
        //    Своего рантайма не создаём — используем переданный Handle.
        let _guard = self.runtime.enter();

        // 3) Конвертация. Теперь Handle::current() внутри tokio
        //    видит контекст ядра, паники не будет.
        TcpListener::from_std(std_listener)
            .map_err(|e| PluginError::InitError(format!(
                "failed to create tokio listener: {}", e
            )))
    }

}

impl Executor for TcpExecutor {
    fn start(&mut self) -> Result<(), PluginError> {
        if self.running.load(Ordering::SeqCst) {
            return Ok(());
        }

        self.config.emit_warnings();

        // 1. Биндим синхронно — ошибки bind'а возвращаются из start().
        let listener = self.bind_listener()?;
        info!(
            connector = %self.name,
            bind_addr = %self.config.bind_addr,
            lua_script = %self.config.lua_script,
            "TCP listener bound"
        );

        // 2. Регистрируем handle.
        let handle = Arc::new(TcpHandle {
            name: self.name.clone(),
            stats: self.stats.clone(),
        });
        register_handle(&self.name, handle);

        // 3. Спавним accept-loop.
        let shutdown = Arc::new(ShutdownSignal::new());
        let state = LoopState {
            name: self.name.clone(),
            config: self.config.clone(),
            sender: self.sender.clone(),
            stats: self.stats.clone(),
            shutdown: shutdown.clone(),
            running: self.running.clone(),
        };

        let task = self.runtime.spawn(async move {
            accept_loop(state, listener).await;
        });

        // 4. Сохраняем state.
        if let Ok(mut g) = self.shutdown.lock() {
            *g = Some(shutdown);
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

        if let Ok(g) = self.shutdown.lock() {
            if let Some(sig) = g.as_ref() {
                sig.set();
            }
        }
        unregister_handle(&self.name);

        // Дропаем JoinHandle — задача сама завершится по сигналу.
        // Джойнить не нужно: shutdown проверяется в select!.
        if let Ok(mut g) = self.task.lock() {
            *g = None;
        }
        if let Ok(mut g) = self.shutdown.lock() {
            *g = None;
        }

        info!(connector = %self.name, "TCP executor stopped");
        Ok(())
    }

    fn update(&mut self, _instance: &ConnectorInstance) -> Result<(), PluginError> {
        Ok(())
    }

    fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }
}

impl Drop for TcpExecutor {
    fn drop(&mut self) {
        if self.running.load(Ordering::SeqCst) {
            warn!(
                connector = %self.name,
                "TcpExecutor dropped while running; calling stop()"
            );
            let _ = self.stop();
        }
    }
}

// =============================================================================
// ACCEPT LOOP
// =============================================================================

struct LoopState {
    name: String,
    config: TcpConfig,
    sender: PluginSender,
    stats: Arc<TcpStats>,
    shutdown: Arc<ShutdownSignal>,
    running: Arc<AtomicBool>,
}

async fn accept_loop(state: LoopState, listener: TcpListener) {
    info!(
        connector = %state.name,
        bind_addr = %state.config.bind_addr,
        "TCP accept loop started"
    );

    loop {
        if state.shutdown.is_set() {
            break;
        }

        tokio::select! {
            _ = state.shutdown.wait() => {
                debug!(connector = %state.name, "accept loop: shutdown");
                break;
            }
            accept = listener.accept() => {
                match accept {
                    Ok((socket, peer)) => {
                        state.stats.total_connections.fetch_add(1, Ordering::SeqCst);
                        state.stats.active_connections.fetch_add(1, Ordering::SeqCst);
                        info!(connector = %state.name, peer = %peer, "client connected");

                        let conn_state = LoopState {
                            name: state.name.clone(),
                            config: state.config.clone(),
                            sender: state.sender.clone(),
                            stats: state.stats.clone(),
                            shutdown: state.shutdown.clone(),
                            running: state.running.clone(),
                        };
                        tokio::spawn(handle_connection(conn_state, socket, peer));
                    }
                    Err(e) => {
                        warn!(connector = %state.name, "accept error: {}", e);
                        if let Ok(mut g) = state.stats.last_error.lock() {
                            *g = Some(e.to_string());
                        }
                    }
                }
            }
        }
    }

    state.running.store(false, Ordering::SeqCst);
    info!(connector = %state.name, "TCP accept loop finished");
}

// =============================================================================
// CONNECTION HANDLER
// =============================================================================

async fn handle_connection(state: LoopState, socket: TcpStream, peer: SocketAddr) {
    let mut reader = BufReader::new(socket);
    let mut line = String::new();
    let mut idle_accum = Duration::ZERO;
    let idle_timeout = if state.config.idle_timeout_ms > 0 {
        Some(Duration::from_millis(state.config.idle_timeout_ms))
    } else {
        None
    };

    loop {
        if state.shutdown.is_set() {
            break;
        }

        line.clear();

        // Читаем с коротким таймаутом, чтобы регулярно проверять
        // shutdown и накапливать idle-время.
        let read_result = tokio::select! {
            _ = state.shutdown.wait() => break,
            r = tokio::time::timeout(POLL_TICK, reader.read_line(&mut line)) => r,
        };

        match read_result {
            Ok(Ok(0)) => {
                info!(peer = %peer, "peer closed connection");
                break;
            }
            Ok(Ok(_n)) => {
                idle_accum = Duration::ZERO;

                let trimmed = line.trim_end_matches(['\r', '\n']);
                if trimmed.is_empty() {
                    continue;
                }

                if (trimmed.len() as u64) > state.config.max_line_len {
                    warn!(
                        peer = %peer,
                        len = trimmed.len(),
                        max = state.config.max_line_len,
                        "line exceeds max_line_len; skipping"
                    );
                    continue;
                }

                state.stats.total_lines.fetch_add(1, Ordering::SeqCst);
                debug!(peer = %peer, line_len = trimmed.len(), "processing line");

                let document = json!({
                    "line": trimmed,
                    "peer": peer.to_string(),
                });

                let (tx, rx) = oneshot::channel();
                let request = PluginRequest::ExecuteLua {
                    script_name: state.config.lua_script.clone(),
                    args: document,
                    respond_to: tx,
                };

                if state.sender.send(request).is_err() {
                    error!(
                        connector = %state.name,
                        peer = %peer,
                        "plugin sender closed; closing connection"
                    );
                    break;
                }

                match rx.await {
                    Ok(Ok(_)) => {
                        // Успех — продолжаем.
                    }
                    Ok(Err(e)) => {
                        error!(
                            connector = %state.name,
                            peer = %peer,
                            script = %state.config.lua_script,
                            "script error: {}", e
                        );
                        if let Ok(mut g) = state.stats.last_error.lock() {
                            *g = Some(e);
                        }
                        if matches!(state.config.on_script_error, OnScriptError::Stop) {
                            info!(
                                connector = %state.name,
                                peer = %peer,
                                "closing connection due to on_script_error=stop"
                            );
                            break;
                        }
                    }
                    Err(_) => {
                        // Lua не ответил (канал закрыт) — ядро останавливается.
                        break;
                    }
                }
            }
            Ok(Err(e)) => {
                warn!(peer = %peer, "read error: {}", e);
                break;
            }
            Err(_) => {
                // Таймаут poll-тика: проверяем idle.
                idle_accum += POLL_TICK;
                if let Some(limit) = idle_timeout {
                    if idle_accum >= limit {
                        info!(
                            peer = %peer,
                            idle_ms = state.config.idle_timeout_ms,
                            "idle timeout exceeded; closing"
                        );
                        break;
                    }
                }
            }
        }
    }

    state.stats.active_connections.fetch_sub(1, Ordering::SeqCst);
    info!(peer = %peer, "client disconnected");
}

// =============================================================================
// ТЕСТЫ
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::OnScriptError;

    fn test_config(bind_addr: &str) -> TcpConfig {
        TcpConfig {
            bind_addr: bind_addr.to_string(),
            lua_script: "handle_scan".to_string(),
            idle_timeout_ms: 0,
            max_line_len: 1_048_576,
            on_script_error: OnScriptError::Skip,
        }
    }

    fn unique_name(prefix: &str) -> String {
        use std::sync::atomic::AtomicU64;
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        format!("{}_{}_{}", prefix, std::process::id(), n)
    }

    #[test]
    fn test_get_handle_returns_none_for_missing() {
        let name = unique_name("missing");
        assert!(get_handle(&name).is_none());
    }

    #[test]
    fn test_unregister_nonexistent_is_noop() {
        let name = unique_name("nonexistent");
        unregister_handle(&name);
        unregister_handle(&name);
        assert!(get_handle(&name).is_none());
    }

    #[test]
    fn test_start_with_invalid_addr_returns_err() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let (sender, _rx) = tokio::sync::mpsc::unbounded_channel();
        let mut ex = TcpExecutor::new(
            unique_name("bad_bind"),
            test_config("256.256.256.256:0"),
            sender,
            rt.handle().clone(),
        );
        assert!(ex.start().is_err());
        assert!(!ex.is_running());
    }

    #[test]
    fn test_stop_without_start_is_ok() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let (sender, _rx) = tokio::sync::mpsc::unbounded_channel();
        let mut ex = TcpExecutor::new(
            unique_name("no_start"),
            test_config("127.0.0.1:0"),
            sender,
            rt.handle().clone(),
        );
        assert!(ex.stop().is_ok());
        assert!(!ex.is_running());
    }

    #[test]
    fn test_stop_is_idempotent() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let (sender, _rx) = tokio::sync::mpsc::unbounded_channel();
        let mut ex = TcpExecutor::new(
            unique_name("idempotent"),
            test_config("127.0.0.1:0"),
            sender,
            rt.handle().clone(),
        );
        assert!(ex.stop().is_ok());
        assert!(ex.stop().is_ok());
    }

    #[test]
    fn test_executor_name() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let (sender, _rx) = tokio::sync::mpsc::unbounded_channel();
        let name = unique_name("named");
        let ex = TcpExecutor::new(
            name.clone(),
            test_config("127.0.0.1:0"),
            sender,
            rt.handle().clone(),
        );
        assert_eq!(ex.name(), name);
    }
}