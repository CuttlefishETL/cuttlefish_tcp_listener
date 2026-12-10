//! Конфигурация TCP-плагина.
//!
//! Плагин слушает TCP-порт и на каждую полученную строку выполняет
//! Lua-скрипт через ядро. Модуль описывает только **входные данные**:
//! `TcpConfig`, `OnScriptError`, `TcpPluginError`, константы плагина.
//!
//! Модуль **не** открывает сокеты и не вызывает Lua — это делает
//! `executor.rs`.

use std::fmt;
use std::str::FromStr;

use cuttlefish::plugin_system::PluginError;
use serde_yaml::{Mapping, Value as YamlValue};
use thiserror::Error;
use tracing::warn;

// =============================================================================
// КОНСТАНТЫ
// =============================================================================

/// Имя плагина в реестре ядра.
pub const PLUGIN_NAME: &str = "TcpPlugin";

/// Версия плагина (semver).
pub const PLUGIN_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Имя типа коннектора в `ConnectorStore::registry`.
pub const CONNECTOR_TYPE_NAME: &str = "tcp_listener";

/// Идентификатор C-ABI-типа объекта «коннектор».
pub const TYPE_CONNECTOR: i32 = 0;

/// Предел длины строки по умолчанию (1 MiB).
///
/// Достаточно для DataMatrix, QR, GS1 и вообще любой разумной
/// полезной нагрузки одной строки. Защищает от случайного или
/// злонамеренного гигантского «кадра», который разъест память.
const DEFAULT_MAX_LINE_LEN: u64 = 1_048_576;

/// Idle-таймаут соединения по умолчанию (5 минут).
///
/// Камера на конвейере обычно шлёт код хотя бы раз в несколько минут.
/// Если данных нет дольше — считаем соединение «мертвым» и закрываем.
/// `0` — отключить idle-таймаут (держать соединение до EOF или shutdown).
const DEFAULT_IDLE_TIMEOUT_MS: u64 = 300_000;

/// Предел одновременных TCP-соединений по умолчанию.
///
/// Каждое соединение = 1 OS-thread (см. `executor.rs`). 256 — разумно
/// для парка сканеров/камер; защищает от OOM/thread-exhaustion при
/// шторме переподключений.
const DEFAULT_MAX_CONNECTIONS: u64 = 256;

/// Таймаут ожидания ответа от kernel на `ExecuteLua`, мс.
///
/// `PluginSender` — `UnboundedSender`, поэтому `send()` не блокируется
/// и не сигнализирует о перегрузке. Единственный способ заметить
/// «kernel завис» — таймаут на `respond_to`. При срабатывании клиенту
/// отвечаем `ERR: kernel timeout`, а соединение остаётся открытым.
///
/// ВНИМАНИЕ: запрос уже поставлен в очередь kernel и будет выполнен
/// позже. Повторная отправка клиентом приведёт к **дублю** записи.
/// `0` — отключить (ждать бесконечно, как раньше).
const DEFAULT_KERNEL_RESPONSE_TIMEOUT_MS: u64 = 0;

// =============================================================================
// OnScriptError
// =============================================================================

/// Что делать с TCP-соединением, если Lua-скрипт вернул ошибку.
///
/// **`Skip` (дефолт).** Ошибка скрипта логируется, соединение остаётся
/// открытым, следующие строки продолжают обрабатываться. Уместно, когда
/// кривой скан не должен останавливать весь поток (брак на линии,
/// шум в оптике).
///
/// **`Stop`.** Соединение закрывается. Слушатель **продолжает** работать
/// и принимать новые соединения. Уместно, если ошибка означает, что
/// скрипт сломан и продолжать чтение бессмысленно: оператор переподключит
/// клиента после починки скрипта.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnScriptError {
    Stop,
    Skip,
}

impl OnScriptError {
    pub fn as_str(&self) -> &'static str {
        match self {
            OnScriptError::Stop => "stop",
            OnScriptError::Skip => "skip",
        }
    }

    pub fn all_values() -> &'static [&'static str] {
        &["skip", "stop"]
    }
}

impl FromStr for OnScriptError {
    type Err = TcpPluginError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "stop" => Ok(OnScriptError::Stop),
            "skip" => Ok(OnScriptError::Skip),
            other => Err(TcpPluginError::ConfigError(format!(
                "invalid 'on_script_error' value '{}'; expected one of {:?}",
                other,
                OnScriptError::all_values()
            ))),
        }
    }
}

impl fmt::Display for OnScriptError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

// =============================================================================
// TcpConfig
// =============================================================================

/// Нормализованная конфигурация TCP-коннектора.
///
/// # Обязательные поля
/// * `bind_addr` — например, `"0.0.0.0:9100"`.
/// * `lua_script` — имя Lua-скрипта.
///
/// # Инварианты
/// После `from_params`: `bind_addr` и `lua_script` непустые (после trim),
/// `max_line_len > 0`. `idle_timeout_ms` может быть `0` (отключён).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TcpConfig {
    /// Адрес для bind (`host:port`). Разбирается `std::net::TcpListener`
    /// и принимает как IP:port, так и hostname:port.
    pub bind_addr: String,

    /// Имя Lua-скрипта, который выполняется на каждую строку.
    pub lua_script: String,

    /// Idle-таймаут соединения, миллисекунды. `0` — отключён.
    pub idle_timeout_ms: u64,

    /// Максимальная длина одной строки в байтах.
    pub max_line_len: u64,

    /// Поведение при ошибке Lua.
    pub on_script_error: OnScriptError,

    pub mode: String,

    /// Максимальное число одновременных TCP-соединений.
    /// Каждое соединение занимает отдельный OS-thread.
    pub max_connections: u64,
        
    /// Таймаут ожидания ответа kernel на один `ExecuteLua`, мс.
    /// `0` — ждать бесконечно (поведение до P1).
    pub kernel_response_timeout_ms: u64,

}

impl TcpConfig {
    pub fn from_params(params: &YamlValue) -> Result<Self, TcpPluginError> {
        let map = params.as_mapping().ok_or_else(|| {
            TcpPluginError::ConfigError(format!(
                "connector params must be a YAML mapping, got {}",
                yaml_kind(params)
            ))
        })?;

        let bind_addr = require_nonempty_str(map, "bind_addr")?;
        let lua_script = require_nonempty_str(map, "lua_script")?;

        let idle_timeout_ms = optional_u64(map, "idle_timeout_ms")?
            .unwrap_or(DEFAULT_IDLE_TIMEOUT_MS);

        let max_line_len = optional_u64(map, "max_line_len")?
            .unwrap_or(DEFAULT_MAX_LINE_LEN);
        if max_line_len == 0 {
            return Err(TcpPluginError::ConfigError(
                "'max_line_len' must be greater than 0".to_string(),
            ));
        }

        let on_script_error = match optional_str(map, "on_script_error")? {
            Some(s) => OnScriptError::from_str(&s)?,
            None => OnScriptError::Skip,
        };
    
        let max_connections = optional_u64(map, "max_connections")?
            .unwrap_or(DEFAULT_MAX_CONNECTIONS);
        if max_connections == 0 {
            return Err(TcpPluginError::ConfigError(
                "'max_connections' must be greater than 0".to_string(),
            ));
        }

        let kernel_response_timeout_ms = optional_u64(map, "kernel_response_timeout_ms")?
            .unwrap_or(DEFAULT_KERNEL_RESPONSE_TIMEOUT_MS);

                  
        let mode = params
            .get("mode")
            .and_then(|v: &serde_yaml::Value| v.as_str())
            .unwrap_or("sandboxed")
            .to_string();

        Ok(TcpConfig {
            bind_addr,
            lua_script,
            idle_timeout_ms,
            max_line_len,
            on_script_error,
            mode,
            max_connections,
            kernel_response_timeout_ms,
        })
    }

    /// Логирует предупреждения о подозрительных комбинациях.
    pub fn emit_warnings(&self) {
        if self.idle_timeout_ms == 0 {
            warn!(
                bind_addr = %self.bind_addr,
                "idle_timeout_ms = 0; dead connections will not be closed automatically"
            );
        }
        if self.bind_addr.starts_with("0.0.0.0") {
            warn!(
                bind_addr = %self.bind_addr,
                "listener bound to all interfaces; ensure network access is restricted"
            );
        }
        if self.max_connections > 4096 {
            warn!(
                max_connections = self.max_connections,
                "very high connection limit: each connection takes an OS thread; \
                 expect large virtual memory usage"
            );
        }
        if self.kernel_response_timeout_ms > 0 {
            warn!(
                bind_addr = %self.bind_addr,
                timeout_ms = self.kernel_response_timeout_ms,
                "kernel_response_timeout_ms > 0: each request uses spawn_blocking; \
                 this adds per-request overhead on hot paths"
            );
        }
    }
}

// =============================================================================
// ВНУТРЕННИЕ ХЕЛПЕРЫ ПАРСИНГА YAML
// =============================================================================

fn yaml_kind(v: &YamlValue) -> &'static str {
    match v {
        YamlValue::Null => "null",
        YamlValue::Bool(_) => "boolean",
        YamlValue::Number(_) => "number",
        YamlValue::String(_) => "string",
        YamlValue::Sequence(_) => "sequence",
        YamlValue::Mapping(_) => "mapping",
        YamlValue::Tagged(_) => "tagged",
    }
}

fn get<'a>(map: &'a Mapping, key: &str) -> Option<&'a YamlValue> {
    map.get(&YamlValue::String(key.to_string()))
}

fn require_nonempty_str(map: &Mapping, key: &str) -> Result<String, TcpPluginError> {
    let value = get(map, key).ok_or_else(|| {
        TcpPluginError::ConfigError(format!("missing required parameter '{}'", key))
    })?;
    let s = value.as_str().ok_or_else(|| {
        TcpPluginError::ConfigError(format!(
            "parameter '{}' must be a string, got {}",
            key,
            yaml_kind(value)
        ))
    })?;
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Err(TcpPluginError::ConfigError(format!(
            "parameter '{}' must not be empty",
            key
        )));
    }
    Ok(trimmed.to_string())
}

fn optional_str(map: &Mapping, key: &str) -> Result<Option<String>, TcpPluginError> {
    let value = match get(map, key) {
        Some(v) => v,
        None => return Ok(None),
    };
    if value.is_null() {
        return Ok(None);
    }
    let s = value.as_str().ok_or_else(|| {
        TcpPluginError::ConfigError(format!(
            "parameter '{}' must be a string, got {}",
            key,
            yaml_kind(value)
        ))
    })?;
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    Ok(Some(trimmed.to_string()))
}

fn optional_u64(map: &Mapping, key: &str) -> Result<Option<u64>, TcpPluginError> {
    let value = match get(map, key) {
        Some(v) => v,
        None => return Ok(None),
    };
    if value.is_null() {
        return Ok(None);
    }
    value.as_u64().map(Some).ok_or_else(|| {
        TcpPluginError::ConfigError(format!(
            "parameter '{}' must be a non-negative integer, got {}",
            key,
            yaml_kind(value)
        ))
    })
}

// =============================================================================
// TcpPluginError
// =============================================================================

/// Единый тип ошибки плагина.
#[derive(Debug, Error)]
pub enum TcpPluginError {
    #[error("Invalid configuration: {0}")]
    ConfigError(String),

    #[error("TCP error: {0}")]
    TcpError(#[from] std::io::Error),

    #[error("Lua script error: {0}")]
    LuaExecutionError(String),

    #[error("Mutex lock error")]
    LockError,

    #[error("Serialization error: {0}")]
    SerializationError(String),

    #[error("Listener '{0}' is not running")]
    ListenerNotRunning(String),

    #[error("Internal error: {0}")]
    Internal(String),
}

impl TcpPluginError {
    pub fn is_config_error(&self) -> bool {
        matches!(self, TcpPluginError::ConfigError(_))
    }
    pub fn is_tcp_error(&self) -> bool {
        matches!(self, TcpPluginError::TcpError(_))
    }
    pub fn is_lua_error(&self) -> bool {
        matches!(self, TcpPluginError::LuaExecutionError(_))
    }
}

impl From<serde_json::Error> for TcpPluginError {
    fn from(e: serde_json::Error) -> Self {
        TcpPluginError::SerializationError(e.to_string())
    }
}

impl From<TcpPluginError> for PluginError {
    fn from(err: TcpPluginError) -> Self {
        PluginError::InitError(err.to_string())
    }
}

// =============================================================================
// ТЕСТЫ
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use serde_yaml::Value as Y;

    fn yaml(pairs: &[(&str, Y)]) -> YamlValue {
        let mut map = Mapping::new();
        for (k, v) in pairs {
            map.insert(Y::String((*k).to_string()), v.clone());
        }
        YamlValue::Mapping(map)
    }

    fn minimal_params() -> YamlValue {
        yaml(&[
            ("bind_addr", Y::String("127.0.0.1:9100".into())),
            ("lua_script", Y::String("handle_scan".into())),
        ])
    }

    #[test]
    fn test_minimal_defaults() {
        let cfg = TcpConfig::from_params(&minimal_params()).unwrap();
        assert_eq!(cfg.bind_addr, "127.0.0.1:9100");
        assert_eq!(cfg.lua_script, "handle_scan");
        assert_eq!(cfg.idle_timeout_ms, DEFAULT_IDLE_TIMEOUT_MS);
        assert_eq!(cfg.max_line_len, DEFAULT_MAX_LINE_LEN);
        assert_eq!(cfg.on_script_error, OnScriptError::Skip);
    }

    #[test]
    fn test_missing_bind_addr() {
        let params = yaml(&[("lua_script", Y::String("s".into()))]);
        let err = TcpConfig::from_params(&params).unwrap_err();
        assert!(err.to_string().contains("'bind_addr'"));
    }

    #[test]
    fn test_missing_lua_script() {
        let params = yaml(&[("bind_addr", Y::String("127.0.0.1:9100".into()))]);
        let err = TcpConfig::from_params(&params).unwrap_err();
        assert!(err.to_string().contains("'lua_script'"));
    }

    #[test]
    fn test_max_line_len_zero_rejected() {
        let params = yaml(&[
            ("bind_addr", Y::String("127.0.0.1:9100".into())),
            ("lua_script", Y::String("s".into())),
            ("max_line_len", Y::Number(0.into())),
        ]);
        let err = TcpConfig::from_params(&params).unwrap_err();
        assert!(err.to_string().contains("'max_line_len'"));
    }

    #[test]
    fn test_invalid_on_script_error() {
        let params = yaml(&[
            ("bind_addr", Y::String("127.0.0.1:9100".into())),
            ("lua_script", Y::String("s".into())),
            ("on_script_error", Y::String("abort".into())),
        ]);
        let err = TcpConfig::from_params(&params).unwrap_err();
        assert!(err.to_string().contains("invalid 'on_script_error'"));
    }

    #[test]
    fn test_non_mapping_rejected() {
        let err = TcpConfig::from_params(&Y::Null).unwrap_err();
        assert!(err.to_string().contains("must be a YAML mapping"));
    }

    #[test]
    fn test_trimming_applied() {
        let params = yaml(&[
            ("bind_addr", Y::String("  127.0.0.1:9100  ".into())),
            ("lua_script", Y::String("  s  ".into())),
        ]);
        let cfg = TcpConfig::from_params(&params).unwrap();
        assert_eq!(cfg.bind_addr, "127.0.0.1:9100");
        assert_eq!(cfg.lua_script, "s");
    }

    #[test]
    fn test_idle_timeout_zero_allowed() {
        let params = yaml(&[
            ("bind_addr", Y::String("127.0.0.1:9100".into())),
            ("lua_script", Y::String("s".into())),
            ("idle_timeout_ms", Y::Number(0.into())),
        ]);
        let cfg = TcpConfig::from_params(&params).unwrap();
        assert_eq!(cfg.idle_timeout_ms, 0);
    }
    #[test]
    fn test_max_connections_default() {
        let cfg = TcpConfig::from_params(&minimal_params()).unwrap();
        assert_eq!(cfg.max_connections, DEFAULT_MAX_CONNECTIONS);
    }

    #[test]
    fn test_max_connections_zero_rejected() {
        let params = yaml(&[
            ("bind_addr", Y::String("127.0.0.1:9100".into())),
            ("lua_script", Y::String("s".into())),
            ("max_connections", Y::Number(0.into())),
        ]);
        let err = TcpConfig::from_params(&params).unwrap_err();
        assert!(err.to_string().contains("'max_connections'"));
    }    
        
    #[test]
    fn test_kernel_timeout_default() {
        let cfg = TcpConfig::from_params(&minimal_params()).unwrap();
        assert_eq!(cfg.kernel_response_timeout_ms, DEFAULT_KERNEL_RESPONSE_TIMEOUT_MS);
    }

    #[test]
    fn test_kernel_timeout_zero_allowed() {
        let params = yaml(&[
            ("bind_addr", Y::String("127.0.0.1:9100".into())),
            ("lua_script", Y::String("s".into())),
            ("kernel_response_timeout_ms", Y::Number(0.into())),
        ]);
        let cfg = TcpConfig::from_params(&params).unwrap();
        assert_eq!(cfg.kernel_response_timeout_ms, 0);
    }
}

