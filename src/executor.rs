use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use cuttlefish::connectors::ConnectorInstance;
use cuttlefish::plugin_system::{Executor, PluginError, PluginRequest, PluginSender};
use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener as TokioListener;
use tokio::net::TcpStream as TokioStream;
use tokio::runtime::Handle;
use tokio::sync::{mpsc, oneshot, Notify};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn};

use crate::config::{OnScriptError, TcpConfig};

// =============================================================================
// КОНСТАНТЫ
// =============================================================================

/// Емкость очереди заданий Lua.
///
/// Это backpressure: если Lua не успевает обрабатывать сообщения,
/// новые клиенты получат `ERR: busy`, а не бесконечно заполнят память.
const LUA_QUEUE_CAPACITY: usize = 4096;

/// Размер буфера чтения TCP.
const TCP_READ_BUFFER_SIZE: usize = 64 * 1024;

// =============================================================================
// СТАТИСТИКА
// =============================================================================

#[derive(Debug, Default)]
pub struct TcpStats {
    pub total_lines: AtomicU64,
    pub total_connections: AtomicU64,
    pub active_connections: AtomicU64,
    pub queued_lua_jobs: AtomicU64,
    pub lua_errors: AtomicU64,
    pub last_error: Mutex<Option<String>>,
}

impl TcpStats {
    fn set_last_error(&self, message: String) {
        if let Ok(mut guard) = self.last_error.lock() {
            *guard = Some(message);
        }
    }
}

// =============================================================================
// HANDLE / REGISTRY
// =============================================================================

pub struct TcpHandle {
    pub name: String,
    pub stats: Arc<TcpStats>,
}

static GLOBAL: OnceLock<Mutex<HashMap<String, Arc<TcpHandle>>>> = OnceLock::new();

fn registry() -> &'static Mutex<HashMap<String, Arc<TcpHandle>>> {
    GLOBAL.get_or_init(|| Mutex::new(HashMap::new()))
}

pub fn register_handle(name: &str, handle: Arc<TcpHandle>) {
    if let Ok(mut registry) = registry().lock() {
        registry.insert(name.to_string(), handle);
    }
}

pub fn unregister_handle(name: &str) {
    if let Ok(mut registry) = registry().lock() {
        registry.remove(name);
    }
}

pub fn get_handle(name: &str) -> Option<Arc<TcpHandle>> {
    let registry = registry().lock().ok()?;
    registry.get(name).cloned()
}

pub fn clear_handles() {
    if let Ok(mut registry) = registry().lock() {
        registry.clear();
    }
}

// =============================================================================
// ЗАДАНИЕ LUA
// =============================================================================

#[derive(Debug)]
struct LuaJob {
    script_name: Arc<str>,
    line: String,
    peer: String,
}

// =============================================================================
// EXECUTOR
// =============================================================================

pub struct TcpExecutor {
    name: String,
    config: TcpConfig,
    sender: PluginSender,
    runtime: Handle,
    shutdown: Arc<Notify>,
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
            shutdown: Arc::new(Notify::new()),
            task: Mutex::new(None),
            running: Arc::new(AtomicBool::new(false)),
            stats: Arc::new(TcpStats::default()),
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

        let std_listener = std::net::TcpListener::bind(&self.config.bind_addr).map_err(|error| {
            PluginError::InitError(format!(
                "bind '{}': {}",
                self.config.bind_addr, error
            ))
        })?;

        std_listener
            .set_nonblocking(true)
            .map_err(|error| {
                PluginError::InitError(format!("set_nonblocking: {}", error))
            })?;

/*
        let listener = TokioListener::from_std(std_listener).map_err(|error| {
            PluginError::InitError(format!("convert listener to tokio: {}", error))
        })?;
*/
        let listener = {
            let _guard = self.runtime.enter();
            TokioListener::from_std(std_listener).map_err(|error| {
                PluginError::InitError(format!("convert listener to tokio: {}", error))
            })?
        };

        let handle = Arc::new(TcpHandle {
            name: self.name.clone(),
            stats: self.stats.clone(),
        });

        register_handle(&self.name, handle);

        let name: Arc<str> = Arc::from(self.name.as_str());
        let config = Arc::new(self.config.clone());
        let sender = self.sender.clone();
        let runtime = self.runtime.clone();
        let shutdown = self.shutdown.clone();
        let running = self.running.clone();
        let stats = self.stats.clone();

        let (lua_tx, lua_rx) = mpsc::channel::<LuaJob>(LUA_QUEUE_CAPACITY);

        let dispatcher_name = Arc::clone(&name);
        let dispatcher_config = Arc::clone(&config);
        let dispatcher_sender = sender.clone();
        let dispatcher_runtime = runtime.clone();
        let dispatcher_stats = Arc::clone(&stats);
        let dispatcher_shutdown = Arc::clone(&shutdown);

        let dispatcher_task = runtime.spawn(async move {
            lua_dispatcher(
                dispatcher_name,
                dispatcher_config,
                dispatcher_sender,
                dispatcher_runtime,
                lua_rx,
                dispatcher_stats,
                dispatcher_shutdown,
            )
            .await;
        });

        let accept_name = Arc::clone(&name);
        let accept_config = Arc::clone(&config);
        let accept_runtime = runtime.clone();
        let accept_shutdown = Arc::clone(&shutdown);
        let accept_stats = Arc::clone(&stats);

        let accept_task = runtime.spawn(async move {
            accept_loop(
                accept_name,
                accept_config,
                listener,
                lua_tx,
                accept_runtime,
                accept_shutdown,
                accept_stats,
            )
            .await;
        });

        if let Ok(mut guard) = self.task.lock() {
            *guard = Some(accept_task);
        }

        self.running.store(true, Ordering::SeqCst);

        info!(
            connector = %self.name,
            bind_addr = %self.config.bind_addr,
            lua_script = %self.config.lua_script,
            queue_capacity = LUA_QUEUE_CAPACITY,
            "TCP executor started"
        );

        tokio::spawn(async move {
            let _ = dispatcher_task.await;
        });

        Ok(())
    }

    fn stop(&mut self) -> Result<(), PluginError> {
        let was_running = self.running.swap(false, Ordering::SeqCst);

        if !was_running {
            return Ok(());
        }

        self.shutdown.notify_waiters();

        if let Ok(mut guard) = self.task.lock() {
            if let Some(task) = guard.take() {
                task.abort();
            }
        }

        unregister_handle(&self.name);

        info!(
            connector = %self.name,
            "TCP executor stopped"
        );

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
            let _ = self.stop();
        }
    }
}

// =============================================================================
// ACCEPT LOOP
// =============================================================================

async fn accept_loop(
    name: Arc<str>,
    config: Arc<TcpConfig>,
    listener: TokioListener,
    lua_tx: mpsc::Sender<LuaJob>,
    runtime: Handle,
    shutdown: Arc<Notify>,
    stats: Arc<TcpStats>,
) {
    loop {
        tokio::select! {
            _ = shutdown.notified() => {
                debug!(
                    connector = %name,
                    "TCP accept loop received shutdown signal"
                );
                break;
            }

            accept_result = listener.accept() => {
                match accept_result {
                    Ok((stream, peer)) => {
                        stats.total_connections.fetch_add(1, Ordering::SeqCst);
                        stats.active_connections.fetch_add(1, Ordering::SeqCst);

                        let connection_name = name.clone();
                        let connection_config = config.clone();
                        let connection_lua_tx = lua_tx.clone();
                        let connection_shutdown = shutdown.clone();
                        let connection_stats = stats.clone();

                        runtime.spawn(async move {
                            handle_connection(
                                connection_name,
                                connection_config,
                                stream,
                                peer,
                                connection_lua_tx,
                                connection_shutdown,
                                connection_stats,
                            )
                            .await;
                        });
                    }

                    Err(error) => {
                        warn!(
                            connector = %name,
                            "TCP accept error: {}",
                            error
                        );

                        // Небольшая пауза защищает от busy-loop при системной ошибке.
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                }
            }
        }
    }

    stats.active_connections.store(0, Ordering::SeqCst);

    debug!(
        connector = %name,
        "TCP accept loop finished"
    );
}

// =============================================================================
// CONNECTION HANDLER
// =============================================================================
async fn handle_connection(
    name: Arc<str>,
    config: Arc<TcpConfig>,
    stream: TokioStream,
    peer: SocketAddr,
    lua_tx: mpsc::Sender<LuaJob>,
    shutdown: Arc<Notify>,
    stats: Arc<TcpStats>,
) {
    let _ = stream.set_nodelay(true);

    let peer_string = peer.to_string();
    let script_name: Arc<str> = Arc::from(config.lua_script.as_str());

    let mut reader = BufReader::with_capacity(TCP_READ_BUFFER_SIZE, stream);
    let mut line_buffer = Vec::with_capacity(1024);

    loop {
        line_buffer.clear();

        let read_result = tokio::select! {
            _ = shutdown.notified() => {
                debug!(
                    connector = %name,
                    peer = %peer,
                    "TCP connection received shutdown signal"
                );
                break;
            }

            read_result = reader.read_until(b'\n', &mut line_buffer) => {
                read_result
            }
        };

        match read_result {
            Ok(0) => {
                debug!(
                    connector = %name,
                    peer = %peer,
                    "TCP connection closed by peer"
                );
                break;
            }

            Ok(_) => {
                let line = String::from_utf8_lossy(&line_buffer);
                let trimmed_line = line.trim_end_matches(['\r', '\n']);

                if trimmed_line.is_empty() {
                    continue;
                }

                if trimmed_line.len() as u64 > config.max_line_len {
                    warn!(
                        connector = %name,
                        peer = %peer,
                        line_len = trimmed_line.len(),
                        "TCP line exceeds configured maximum length"
                    );

                    if write_response(&mut reader, b"ERR: too long\n")
                        .await
                        .is_err()
                    {
                        break;
                    }

                    continue;
                }

                stats.total_lines.fetch_add(1, Ordering::SeqCst);

                let job = LuaJob {
                    script_name: Arc::clone(&script_name),
                    line: trimmed_line.to_owned(),
                    peer: peer_string.clone(),
                };

                match lua_tx.try_send(job) {
                    Ok(()) => {
                        stats.queued_lua_jobs.fetch_add(1, Ordering::SeqCst);

                        if write_response(&mut reader, b"OK\n")
                            .await
                            .is_err()
                        {
                            warn!(
                                connector = %name,
                                peer = %peer,
                                "failed to write TCP ACK"
                            );
                            break;
                        }
                    }

                    Err(mpsc::error::TrySendError::Full(_)) => {
                        stats.set_last_error("Lua queue is full".to_string());

                        warn!(
                            connector = %name,
                            peer = %peer,
                            queue_capacity = LUA_QUEUE_CAPACITY,
                            "Lua queue is full"
                        );

                        if write_response(&mut reader, b"ERR: busy\n")
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }

                    Err(mpsc::error::TrySendError::Closed(_)) => {
                        stats.set_last_error("Lua dispatcher is closed".to_string());

                        error!(
                            connector = %name,
                            peer = %peer,
                            "Lua dispatcher is closed"
                        );

                        let _ = write_response(&mut reader, b"ERR: closed\n").await;
                        break;
                    }
                }
            }

            Err(error) => {
                warn!(
                    connector = %name,
                    peer = %peer,
                    "TCP read error: {}",
                    error
                );
                break;
            }
        }
    }

    stats.active_connections.fetch_sub(1, Ordering::SeqCst);

    debug!(
        connector = %name,
        peer = %peer,
        "TCP connection handler finished"
    );
}

async fn write_response(
    reader: &mut BufReader<TokioStream>,
    response: &[u8],
) -> Result<(), std::io::Error> {
    reader.get_mut().write_all(response).await
}

// =============================================================================
// LUA DISPATCHER
// =============================================================================

async fn lua_dispatcher(
    name: Arc<str>,
    config: Arc<TcpConfig>,
    sender: PluginSender,
    runtime: Handle,
    mut lua_rx: mpsc::Receiver<LuaJob>,
    stats: Arc<TcpStats>,
    shutdown: Arc<Notify>,
) {
    loop {
        let job = tokio::select! {
            _ = shutdown.notified() => {
                debug!(
                    connector = %name,
                    "Lua dispatcher received shutdown signal"
                );
                break;
            }

            job = lua_rx.recv() => {
                match job {
                    Some(job) => job,
                    None => {
                        debug!(
                            connector = %name,
                            "Lua dispatcher input channel closed"
                        );
                        break;
                    }
                }
            }
        };

        stats.queued_lua_jobs.fetch_sub(1, Ordering::SeqCst);

        spawn_lua_and_forget(
            Arc::clone(&name),
            Arc::clone(&config),
            sender.clone(),
            runtime.clone(),
            job,
            Arc::clone(&stats),
            Arc::clone(&shutdown),
        );
    }

    debug!(
        connector = %name,
        "Lua dispatcher finished"
    );
}

fn spawn_lua_and_forget(
    name: Arc<str>,
    config: Arc<TcpConfig>,
    sender: PluginSender,
    runtime: Handle,
    job: LuaJob,
    stats: Arc<TcpStats>,
    shutdown: Arc<Notify>,
) {
    let (response_tx, response_rx) = oneshot::channel::<Result<serde_json::Value, String>>();

    let request = PluginRequest::ExecuteLua {
        script_name: job.script_name.to_string(),
        args: json!({
            "line": job.line,
            "peer": job.peer,
        }),
        respond_to: response_tx,
    };

    if let Err(error) = sender.send(request) {
        stats.lua_errors.fetch_add(1, Ordering::SeqCst);
        stats.set_last_error(format!("failed to send Lua request: {}", error));

        error!(
            connector = %name,
            peer = %job.peer,
            "failed to send Lua request: {}",
            error
        );

        return;
    }

    runtime.spawn(async move {
        match response_rx.await {
            Ok(Ok(_value)) => {
                // Fire-and-forget: результат Lua клиенту не отправляется.
                debug!(
                    connector = %name,
                    peer = %job.peer,
                    "Lua script completed"
                );
            }

            Ok(Err(script_error)) => {
                stats.lua_errors.fetch_add(1, Ordering::SeqCst);
                stats.set_last_error(script_error.clone());

                error!(
                    connector = %name,
                    peer = %job.peer,
                    "Lua script error: {}",
                    script_error
                );

                if matches!(config.on_script_error, OnScriptError::Stop) {
                    warn!(
                        connector = %name,
                        "stopping TCP acceptance after Lua script error"
                    );

                    shutdown.notify_waiters();
                }
            }

            Err(_) => {
                stats.lua_errors.fetch_add(1, Ordering::SeqCst);
                stats.set_last_error("Lua response channel was closed".to_string());

                error!(
                    connector = %name,
                    peer = %job.peer,
                    "Lua response channel was closed"
                );
            }
        }
    });
}