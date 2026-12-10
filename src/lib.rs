//! Плагин `TcpPlugin` — источник событий из TCP.
//!
//! Слушает TCP-порт, построчно читает данные и на каждую строку
//! выполняет Lua-скрипт через ядро (`PluginRequest::ExecuteLua`).
//! Коннектор имеет направление `Direction::Source`.
//!
//! # C-ABI
//!
//! Единственный объект для Lua — `TcpConnector` с единственным
//! методом `stats()`. Методы commit/pause/resume/lag из Kafka-версии
//! удалены: в TCP-модели нет offset'ов и партиций.
//!
//! # Порядок вызовов ядром
//!
//! 1. `create_plugin()`
//! 2. `Plugin::register_connectors`
//! 3. `Plugin::init`
//! 4. `Plugin::create_executor` → `Executor::start`/`stop`
//! 5. Lua `get_connector(name)` → `create_object` → `call_method("stats")`

mod config;
mod executor;
mod host_api;

use std::ffi::{c_char, c_void, CStr};
use std::panic::{self, AssertUnwindSafe};
use std::sync::{Arc, RwLock, RwLockWriteGuard};

use cuttlefish::commons::PluginVersions;
use cuttlefish::connectors::templates::Direction;
use cuttlefish::connectors::{ConnectorStore, ConnectorTemplate, DataType, ParamMeta};
use cuttlefish::plugin_system::c_interface::{
    MethodEntry, ObjectType, PluginExports, ValueType, TYPE_TABLE,
};
use cuttlefish::plugin_system::capability::CapabilityToken;
use cuttlefish::plugin_system::{Executor, Plugin, PluginError, PluginSender};
use serde_json::json;
use tokio::runtime::Handle;
use tracing::{error, info, warn};

use crate::config::{TcpConfig, CONNECTOR_TYPE_NAME, PLUGIN_NAME, PLUGIN_VERSION, TYPE_CONNECTOR};
use crate::executor::{get_handle, TcpExecutor, TcpHandle};

// =============================================================================
// C-ABI: СТРУКТУРЫ
// =============================================================================

#[repr(C)]
struct TcpConnector {
    type_id: i32,
    handle: Arc<TcpHandle>,
}

#[repr(C)]
struct TcpTable {
    type_id: i32,
    data: serde_json::Value,
}

fn make_table_ptr(data: serde_json::Value) -> *mut c_void {
    Box::into_raw(Box::new(TcpTable {
        type_id: TYPE_TABLE,
        data,
    })) as *mut c_void
}

fn make_error_ptr(msg: impl Into<String>) -> *mut c_void {
    make_table_ptr(json!({ "error": msg.into() }))
}

fn extract_panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&'static str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "<non-string panic payload>".to_string()
    }
}

// =============================================================================
// C-ABI: create_object
// =============================================================================

#[unsafe(no_mangle)]
pub unsafe extern "C" fn create_object(
    connector_name: *const c_char,
    out_type_id: *mut i32,
) -> *mut c_void {
    if connector_name.is_null() || out_type_id.is_null() {
        return std::ptr::null_mut();
    }
    let name = match CStr::from_ptr(connector_name).to_str() {
        Ok(s) => s,
        Err(_) => {
            error!("create_object: connector_name is not valid UTF-8");
            return std::ptr::null_mut();
        }
    };
    let handle = match get_handle(name) {
        Some(h) => h,
        None => return std::ptr::null_mut(),
    };
    let obj = Box::new(TcpConnector {
        type_id: TYPE_CONNECTOR,
        handle,
    });
    *out_type_id = TYPE_CONNECTOR;
    Box::into_raw(obj) as *mut c_void
}

// =============================================================================
// C-ABI: get_object_type
// =============================================================================

#[unsafe(no_mangle)]
pub unsafe extern "C" fn get_object_type(obj: *mut c_void) -> i32 {
    if obj.is_null() {
        return -1;
    }
    *(obj as *const i32)
}

// =============================================================================
// C-ABI: destroy_object
// =============================================================================

#[unsafe(no_mangle)]
pub unsafe extern "C" fn destroy_object(obj: *mut c_void) {
    if obj.is_null() {
        return;
    }
    let type_id = *(obj as *const i32);
    match type_id {
        TYPE_CONNECTOR => {
            let _ = Box::from_raw(obj as *mut TcpConnector);
        }
        TYPE_TABLE => {
            let _ = Box::from_raw(obj as *mut TcpTable);
        }
        _ => {
            warn!(type_id, "destroy_object: unknown type_id");
        }
    }
}

// =============================================================================
// C-ABI: call_method
// =============================================================================

#[unsafe(no_mangle)]
pub unsafe extern "C" fn call_method(
    obj: *mut c_void,
    method_index: i32,
    arg_count: i32,
    arg_types: *const ValueType,
    arg_values: *const *const c_void,
) -> *mut c_void {
    let obj_addr = obj as usize;
    let result = panic::catch_unwind(AssertUnwindSafe(|| {
        call_method_inner(obj, method_index, arg_count, arg_types, arg_values)
    }));
    match result {
        Ok(ptr) => ptr,
        Err(payload) => {
            let message = extract_panic_message(payload);
            error!(
                method_index,
                obj_addr = format_args!("0x{:x}", obj_addr),
                panic_message = %message,
                "PANIC caught in call_method"
            );
            make_error_ptr(format!("internal panic: {}", message))
        }
    }
}

unsafe fn call_method_inner(
    obj: *mut c_void,
    method_index: i32,
    _arg_count: i32,
    _arg_types: *const ValueType,
    _arg_values: *const *const c_void,
) -> *mut c_void {
    if obj.is_null() {
        return std::ptr::null_mut();
    }
    let type_id = *(obj as *const i32);
    if type_id != TYPE_CONNECTOR {
        return std::ptr::null_mut();
    }
    let connector = &*(obj as *const TcpConnector);
    match method_index {
        0 => handle_stats(connector),
        _ => std::ptr::null_mut(),
    }
}

// =============================================================================
// C-ABI: обработчики методов
// =============================================================================

/// `stats()` — снимок счётчиков коннектора.
///
/// Поля: `name`, `total_lines`, `total_connections`,
/// `active_connections`, `last_error`.
/// `stats()` — снимок счётчиков коннектора.
///
/// Возвращает все счётчики из `TcpStats`, включая диагностику потерь,
/// задержек и последние причины отключений. Используется Lua-скриптами
/// для мониторинга и операторами для разбора инцидентов.
unsafe fn handle_stats(connector: &TcpConnector) -> *mut c_void {
    use std::sync::atomic::Ordering;

    let stats = &connector.handle.stats;
    let last_error = stats.last_error.lock().ok().and_then(|g| g.clone());
    let last_disconnect = stats
        .last_disconnect_reason
        .lock()
        .ok()
        .and_then(|g| g.clone());

    make_table_ptr(json!({
        "name": connector.handle.name,
        "running": true,

        // базовые счётчики
        "total_lines":        stats.total_lines.load(Ordering::SeqCst),
        "total_connections":  stats.total_connections.load(Ordering::SeqCst),
        "active_connections": stats.active_connections.load(Ordering::SeqCst),
        "lua_errors":         stats.lua_errors.load(Ordering::SeqCst),

        // P0: reject по лимиту коннектов
        "connections_rejected": stats.connections_rejected.load(Ordering::Relaxed),

        // P1: состояние kernel
        "kernel_closed":  stats.kernel_closed.load(Ordering::Relaxed),
        "kernel_timeout": stats.kernel_timeout.load(Ordering::Relaxed),

        // потери / восстановления
        "lost_lines":        stats.lost_lines.load(Ordering::Relaxed),
        "lost_lines_bytes":  stats.lost_lines_bytes.load(Ordering::Relaxed),
        "recovered_on_eof":  stats.recovered_on_eof.load(Ordering::Relaxed),
        "disconnects_total": stats.disconnects_total.load(Ordering::Relaxed),

        // диагностика задержек
        "slow_accepts":     stats.slow_accepts.load(Ordering::Relaxed),
        "slow_accept_ns":   stats.slow_accept_ns.load(Ordering::Relaxed),
        "send_blocked":     stats.send_blocked.load(Ordering::Relaxed),
        "send_blocked_ns":  stats.send_blocked_ns.load(Ordering::Relaxed),
        "lua_wait_blocked": stats.lua_wait_blocked.load(Ordering::Relaxed),
        "lua_wait_ns":      stats.lua_wait_ns.load(Ordering::Relaxed),

        // последние события
        "last_error":             last_error,
        "last_disconnect_reason": last_disconnect,
    }))
}

// =============================================================================
// C-ABI: plugin_exports
// =============================================================================
// =============================================================================
// C-ABI: create_plugin / destroy_plugin
// =============================================================================

/// Создаёт инстанс плагина.
///
/// # ABI
///
/// `Box<dyn Plugin>` — fat pointer (16 байт: data + vtable). Через
/// thin `*mut c_void` (8 байт) его передать напрямую нельзя — vtable
/// потеряется, и сервер при вызове `.name()` / любого метода трейта
/// упадёт с access violation по мусорному адресу.
///
/// Используем **double indirection**: в куче лежит `Box<dyn Plugin>`
/// (16 байт), наружу возвращается thin-указатель на него. Парная
/// `destroy_plugin` восстанавливает `Box<Box<dyn Plugin>>`.
///
/// # Контракт с сервером
///
/// Сервер должен интерпретировать возвращённый указатель как
/// `*mut Box<dyn Plugin>` и затем разыменовать: `*ptr` даёт
/// `Box<dyn Plugin>`, у которого vtable валиден.
#[unsafe(no_mangle)]
pub extern "C" fn create_plugin() -> *mut c_void {
    let plugin: Box<dyn Plugin> = Box::new(TcpPlugin::new());
    let boxed: Box<Box<dyn Plugin>> = Box::new(plugin);
    Box::into_raw(boxed) as *mut c_void
}

/// Уничтожает инстанс, созданный `create_plugin`.
///
/// # Safety
///
/// `ptr` — указатель, ранее полученный из `create_plugin`, либо `null`.
/// Повторное освобождение запрещено.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn destroy_plugin(ptr: *mut c_void) {
    if ptr.is_null() {
        return;
    }
    let _ = Box::from_raw(ptr as *mut Box<dyn Plugin>);
}

#[unsafe(no_mangle)]
pub extern "C" fn plugin_exports() -> *const PluginExports {
    static METHODS_CONNECTOR: [MethodEntry; 1] = [MethodEntry {
        name: b"stats\0".as_ptr() as *const c_char,
        returns_object: true,
        persistent_arg_index: -1,
    }];

    static OBJECT_TYPES: [ObjectType; 2] = [
        ObjectType {
            type_id: TYPE_CONNECTOR,
            methods: METHODS_CONNECTOR.as_ptr(),
            method_count: METHODS_CONNECTOR.len(),
        },
        ObjectType {
            type_id: TYPE_TABLE,
            methods: std::ptr::null(),
            method_count: 0,
        },
    ];

    static EXPORTS: PluginExports = PluginExports {
        plugin_name: b"TcpPlugin\0".as_ptr() as *const c_char,
        create_object,
        call_method,
        destroy_object,
        get_object_type,
        object_types: OBJECT_TYPES.as_ptr(),
        object_type_count: OBJECT_TYPES.len(),
    };

    &EXPORTS
}

// =============================================================================
// ПЛАГИН
// =============================================================================
pub struct TcpPlugin {
    init_count: u32,
}

impl TcpPlugin {
    pub fn new() -> Self {
        Self { init_count: 0 }
    }
}

impl Default for TcpPlugin {
    fn default() -> Self {
        Self::new()
    }
}

const _: () = assert!(std::mem::size_of::<TcpPlugin>() > 0);

impl Plugin for TcpPlugin {
    fn name(&self) -> &str {
        PLUGIN_NAME
    }

    fn version(&self) -> PluginVersions {
        let version = env!("CARGO_PKG_VERSION");             // есть всегда
        let core_version = env!("CARGO_CORE_VERSION");       // теперь есть
        let plugin_api_version = env!("CARGO_PLUGIN_API_VERSION"); // теперь есть
        let build: u32 = env!("BUILD_NUMBER").parse().unwrap_or(0);
        PluginVersions::new(version, plugin_api_version, core_version, build)
    }

    fn register_connectors(&self, store: &ConnectorStore) -> Result<(), PluginError> {
        info!("Registering TCP listener connector template");

        let template = ConnectorTemplate::new("TCP Listener", Direction::Source)
            .plugin(PLUGIN_NAME.to_string())
            .description("Listens on a TCP port and executes a Lua script for each received line")
            .param(
                "bind_addr".to_string(),
                ParamMeta::new(DataType::String)
                    .required(true)
                    .description("Address to bind, e.g. '0.0.0.0:9100'")
                    .order(1),
            )
            .param(
                "lua_script".to_string(),
                ParamMeta::new(DataType::String)
                    .required(true)
                    .description("Lua script to execute for each received line")
                    .order(2),
            )
            .param(
                "idle_timeout_ms".to_string(),
                ParamMeta::new(DataType::Integer)
                    .description("Idle connection timeout, ms (0 = disabled)")
                    .default(serde_yaml::Value::Number(300_000.into()))
                    .min(0.0)
                    .order(3),
            )
            .param(
                "max_line_len".to_string(),
                ParamMeta::new(DataType::Integer)
                    .description("Maximum bytes per line")
                    .default(serde_yaml::Value::Number(1_048_576u64.into()))
                    .min(1.0)
                    .order(4),
            )
            .param(
                "on_script_error".to_string(),
                ParamMeta::new(DataType::String)
                    .description("'skip' — log and continue; 'stop' — close connection")
                    .default(serde_yaml::Value::String("skip".into()))
                    .order(5),
            )
             .param(
            "mode".to_string(),
            ParamMeta::new(DataType::Choice)
                .choices(vec![
                    serde_yaml::Value::String("sandboxed".to_string()),
                    serde_yaml::Value::String("admin".to_string()),
                ])
                .default(serde_yaml::Value::String("sandboxed".to_string()))
                .description("Режим выполнения Lua: sandboxed (ограниченный) или admin (полный доступ)")
                .order(4),
            )
            .param(
                "kernel_response_timeout_ms".to_string(),
                ParamMeta::new(DataType::Integer)
                    .description(
                        "Timeout waiting for kernel response to ExecuteLua, ms \
                         (0 = wait forever)",
                    )
                    .default(serde_yaml::Value::Number(60_000.into()))
                    .min(0.0)
                    .order(5),
            )            
            .param(
            "mode".to_string(),
            ParamMeta::new(DataType::Choice)
                .choices(vec![
                    serde_yaml::Value::String("sandboxed".to_string()),
                    serde_yaml::Value::String("admin".to_string()),
                ])
                .default(serde_yaml::Value::String("sandboxed".to_string()))
                .description("Режим выполнения Lua: sandboxed (ограниченный) или admin (полный доступ)")
                .order(6),   // ← было 4; сдвигаем, чтобы не пересекаться с max_line_len
            )
            .param(
                "max_connections".to_string(),
                ParamMeta::new(DataType::Integer)
                    .description(
                        "Maximum simultaneous TCP connections \
                         (each consumes one OS thread)",
                    )
                    .default(serde_yaml::Value::Number(256.into()))
                    .min(1.0)
                    .order(7),
            );            

        let mut registry = lock_ignore_poison_rw(&store.registry);
        registry.insert("tcp_listener".to_string(), template);
        info!("Tcp listener template registered");

        Ok(())
    }

    fn create_executor(
        &self,
        connector_name: &str,
        params: &serde_yaml::Value,
        api_sender: PluginSender,
        token: CapabilityToken,
        runtime_handle: Handle,
    ) -> Result<Option<Box<dyn Executor>>, PluginError> {

         println!("[TcpPlugin] create_executor ENTERED for '{}'", connector_name);

        let config = TcpConfig::from_params(params)?;
        let executor = TcpExecutor::new(
            connector_name.to_string(),
            token,
            config,
            api_sender,
            runtime_handle,
        );
        Ok(Some(Box::new(executor)))
    }

    fn init(&mut self) -> Result<(), PluginError> {
        self.init_count += 1;
        info!(init_count = self.init_count, "TcpPlugin initialized");
        Ok(())
    }

    fn cleanup(&mut self) -> Result<(), PluginError> {
        executor::clear_handles();
        info!(init_count = self.init_count, "TcpPlugin cleaned up");
        Ok(())
    }
    
    fn validate_versions(&self, _versions:cuttlefish::commons::Versions) -> bool {
        true
    }
    
    fn validate_connector_instance(&self, _instance: &cuttlefish::connectors::ConnectorInstance) -> Result<(), Vec<cuttlefish::connectors::ValidationError>> {
        Ok(())
    }

}

fn lock_ignore_poison_rw<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    match lock.write() {
        Ok(g) => g,
        Err(poisoned) => {
            warn!("RwLock was poisoned (write), recovering");
            poisoned.into_inner()
        }
    }
}

