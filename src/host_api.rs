//! Регистрация Host API ядра.
//!
//! Сервер передаёт плагину указатели на `MetricsApi`, `ContextApi`,
//! `ConfigApi` при загрузке. TCP-плагин сам их не использует, но
//! сохраняет в статиках — на случай будущего расширения и чтобы
//! подавить warning «Host API not registered».
//!
//! Пути импорта соответствуют оригинальному `metrics.rs`; если в
//! вашей версии cuttlefish они переехали — поправьте `use`.

use std::sync::OnceLock;

use cuttlefish::metrics::host_api::{ContextApi, MetricsApi, HOST_API_VERSION};
use cuttlefish::plugin_system::c_interface::ConfigApi;
use tracing::{error, info, warn};

static HOST_METRICS_API: OnceLock<MetricsApi> = OnceLock::new();
static HOST_CONTEXT_API: OnceLock<ContextApi> = OnceLock::new();

/// Экспортируемая функция: ядро вызывает её при загрузке `.dll`.
///
/// # Safety
///
/// Указатели валидны на протяжении всей жизни процесса (ядро держит
/// их в статике). Плагин сохраняет копии структур в своих статиках.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn register_host_api(
    metrics_api: *const MetricsApi,
    context_api: *const ContextApi,
    config_api: *const ConfigApi,
) -> u32 {
    if metrics_api.is_null() || context_api.is_null() || config_api.is_null() {
        error!("register_host_api: null pointer received");
        return 0;
    }
    let metrics = *metrics_api;
    let context = *context_api;
    if metrics.version != HOST_API_VERSION || context.version != HOST_API_VERSION {
        error!(
            "register_host_api: version mismatch (metrics={}, context={}, expected={})",
            metrics.version, context.version, HOST_API_VERSION
        );
        return 0;
    }
    if HOST_METRICS_API.set(metrics).is_err() {
        warn!(
            "register_host_api: metrics API already registered; \
             keeping previously registered version (soft-reload?)"
        );
    }
    if HOST_CONTEXT_API.set(context).is_err() {
        warn!(
            "register_host_api: context API already registered; \
             keeping previously registered version (soft-reload?)"
        );
    }
    info!("Host API registered (version {})", HOST_API_VERSION);
    1
}
