use actix_web::{HttpResponse, Responder, get, http::header, web};
use serde::Deserialize;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::Semaphore;

pub const DEFAULT_CPU_SECONDS: u64 = 30;
pub const MIN_CPU_SECONDS: u64 = 1;
pub const MAX_CPU_SECONDS: u64 = 300;
pub const DEFAULT_CPU_FREQUENCY: i32 = 99;
pub const MIN_CPU_FREQUENCY: i32 = 1;
pub const MAX_CPU_FREQUENCY: i32 = 1000;

static CPU_PROFILE_SEMAPHORE: OnceLock<Arc<Semaphore>> = OnceLock::new();

fn cpu_profile_semaphore() -> Arc<Semaphore> {
    Arc::clone(CPU_PROFILE_SEMAPHORE.get_or_init(|| Arc::new(Semaphore::new(1))))
}

#[derive(Debug, Deserialize, Default)]
pub struct CpuProfileQuery {
    #[serde(default)]
    pub seconds: Option<u64>,
    #[serde(default)]
    pub frequency: Option<i32>,
    #[serde(default)]
    pub format: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
pub struct HeapProfileQuery {
    #[serde(default)]
    pub format: Option<String>,
}

fn json_error(
    status: actix_web::http::StatusCode,
    code: &str,
    message: impl Into<String>,
) -> HttpResponse {
    HttpResponse::build(status).json(serde_json::json!({
        "error": message.into(),
        "code": code,
    }))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CpuFormat {
    Proto,
    Flamegraph,
}

impl CpuFormat {
    fn parse(raw: Option<&str>) -> std::result::Result<Self, String> {
        match raw.map(str::trim).filter(|s| !s.is_empty()) {
            None | Some("proto") | Some("pb") => Ok(Self::Proto),
            Some("flamegraph") | Some("svg") => Ok(Self::Flamegraph),
            Some(other) => Err(format!(
                "invalid CPU profile format '{other}': expected 'proto' or 'flamegraph'"
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HeapFormat {
    Proto,
    Stats,
}

impl HeapFormat {
    fn parse(raw: Option<&str>) -> std::result::Result<Self, String> {
        match raw.map(str::trim).filter(|s| !s.is_empty()) {
            None | Some("proto") | Some("pb") => Ok(Self::Proto),
            Some("stats") | Some("json") => Ok(Self::Stats),
            Some(other) => Err(format!(
                "invalid heap profile format '{other}': expected 'proto' or 'stats'"
            )),
        }
    }
}

/// Captures an on-demand CPU profile (`pprof` protobuf gzip or SVG flamegraph).
pub async fn capture_cpu_profile_response(
    seconds: Option<u64>,
    frequency: Option<i32>,
    format: Option<&str>,
) -> HttpResponse {
    let secs = seconds.unwrap_or(DEFAULT_CPU_SECONDS);
    if !(MIN_CPU_SECONDS..=MAX_CPU_SECONDS).contains(&secs) {
        return json_error(
            actix_web::http::StatusCode::BAD_REQUEST,
            "invalid_seconds",
            format!(
                "seconds must be between {} and {} (got {})",
                MIN_CPU_SECONDS, MAX_CPU_SECONDS, secs
            ),
        );
    }

    let freq = frequency.unwrap_or(DEFAULT_CPU_FREQUENCY);
    if !(MIN_CPU_FREQUENCY..=MAX_CPU_FREQUENCY).contains(&freq) {
        return json_error(
            actix_web::http::StatusCode::BAD_REQUEST,
            "invalid_frequency",
            format!(
                "frequency must be between {} and {} Hz (got {})",
                MIN_CPU_FREQUENCY, MAX_CPU_FREQUENCY, freq
            ),
        );
    }

    let fmt = match CpuFormat::parse(format) {
        Ok(f) => f,
        Err(msg) => {
            return json_error(
                actix_web::http::StatusCode::BAD_REQUEST,
                "invalid_format",
                msg,
            );
        }
    };

    let Ok(_permit) = cpu_profile_semaphore().try_acquire_owned() else {
        return json_error(
            actix_web::http::StatusCode::CONFLICT,
            "profile_in_progress",
            "CPU profile capture already in progress",
        );
    };

    #[cfg(unix)]
    {
        let guard = match pprof::ProfilerGuardBuilder::default()
            .frequency(freq)
            .blocklist(&["libc", "libgcc", "pthread", "vdso"])
            .build()
        {
            Ok(g) => g,
            Err(e) => {
                return json_error(
                    actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                    "profiler_start_failed",
                    format!("failed to start CPU profiler: {e}"),
                );
            }
        };

        tokio::time::sleep(Duration::from_secs(secs)).await;

        let encoded = tokio::task::spawn_blocking(move || -> anyhow::Result<Vec<u8>> {
            use std::io::Write as _;
            let report = guard.report().build()?;
            match fmt {
                CpuFormat::Proto => {
                    use pprof::protos::Message as _;
                    let profile = report.pprof()?;
                    let mut raw = Vec::new();
                    profile.write_to_vec(&mut raw)?;
                    let mut enc =
                        flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
                    enc.write_all(&raw)?;
                    Ok(enc.finish()?)
                }
                CpuFormat::Flamegraph => {
                    let mut svg = Vec::new();
                    report.flamegraph(&mut svg)?;
                    if svg.is_empty() {
                        svg = br##"<svg xmlns="http://www.w3.org/2000/svg" width="600" height="80"><rect width="100%" height="100%" fill="#111827"/><text x="20" y="45" fill="#e5e7eb" font-family="monospace" font-size="14">No CPU samples recorded during capture window</text></svg>"##.to_vec();
                    }
                    Ok(svg)
                }
            }
        })
        .await;

        match encoded {
            Ok(Ok(bytes)) => match fmt {
                CpuFormat::Proto => HttpResponse::Ok()
                    .content_type("application/octet-stream")
                    .insert_header((
                        header::CONTENT_DISPOSITION,
                        "attachment; filename=\"profile.pb.gz\"",
                    ))
                    .body(bytes),
                CpuFormat::Flamegraph => HttpResponse::Ok()
                    .content_type("image/svg+xml; charset=utf-8")
                    .body(bytes),
            },
            Ok(Err(e)) => json_error(
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                "profiler_encode_failed",
                format!("failed to build CPU profile: {e}"),
            ),
            Err(e) => json_error(
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                "profiler_task_panicked",
                format!("CPU profile task panicked: {e}"),
            ),
        }
    }

    #[cfg(not(unix))]
    {
        let _ = fmt;
        json_error(
            actix_web::http::StatusCode::NOT_IMPLEMENTED,
            "unsupported_platform",
            "CPU profiling via pprof is only supported on Unix platforms",
        )
    }
}

/// Captures an on-demand heap profile (`jemalloc_pprof`) or process memory JSON stats.
pub async fn capture_heap_profile_response(format: Option<&str>) -> HttpResponse {
    let fmt = match HeapFormat::parse(format) {
        Ok(f) => f,
        Err(msg) => {
            return json_error(
                actix_web::http::StatusCode::BAD_REQUEST,
                "invalid_format",
                msg,
            );
        }
    };

    match fmt {
        HeapFormat::Stats => {
            let stats = tokio::task::spawn_blocking(collect_process_memory_stats)
                .await
                .unwrap_or_else(|_| serde_json::json!({ "error": "failed collecting stats" }));
            HttpResponse::Ok().json(stats)
        }
        HeapFormat::Proto => dump_jemalloc_heap_pprof().await,
    }
}

fn collect_process_memory_stats() -> serde_json::Value {
    let mut sys = sysinfo::System::new();
    sys.refresh_memory();
    let pid = sysinfo::get_current_pid().ok();
    let (rss_bytes, virtual_bytes) = if let Some(p) = pid
        && sys.refresh_process(p)
        && let Some(proc_info) = sys.process(p)
    {
        (proc_info.memory(), proc_info.virtual_memory())
    } else {
        (0, 0)
    };
    let heap_compiled = cfg!(all(feature = "profiling-heap", not(target_env = "msvc")));
    let heap_active = jemalloc_heap_active();

    serde_json::json!({
        "pid": pid.map(|p| p.as_u32()),
        "process_rss_bytes": rss_bytes,
        "process_virtual_bytes": virtual_bytes,
        "system_memory_total_bytes": sys.total_memory(),
        "heap_profiler_compiled": heap_compiled,
        "heap_profiler_active": heap_active,
    })
}

fn jemalloc_heap_active() -> bool {
    #[cfg(all(feature = "profiling-heap", not(target_env = "msvc")))]
    {
        jemalloc_pprof::PROF_CTL
            .as_ref()
            .and_then(|ctl| ctl.try_lock().ok().map(|g| g.activated()))
            .unwrap_or(false)
    }
    #[cfg(not(all(feature = "profiling-heap", not(target_env = "msvc"))))]
    {
        false
    }
}

async fn dump_jemalloc_heap_pprof() -> HttpResponse {
    #[cfg(all(feature = "profiling-heap", not(target_env = "msvc")))]
    {
        let Some(ctl) = jemalloc_pprof::PROF_CTL.as_ref() else {
            return json_error(
                actix_web::http::StatusCode::NOT_IMPLEMENTED,
                "heap_profiling_inactive",
                "jemalloc heap profiling is compiled in, but inactive; start the process with _RJEM_MALLOC_CONF=prof:true (or use ?format=stats)",
            );
        };
        let mut guard = Arc::clone(ctl).lock_owned().await;
        if !guard.activated() {
            return json_error(
                actix_web::http::StatusCode::NOT_IMPLEMENTED,
                "heap_profiling_inactive",
                "jemalloc heap profiling is not active; set _RJEM_MALLOC_CONF=prof:true,prof_active:true at startup (or use ?format=stats)",
            );
        }
        match tokio::task::spawn_blocking(move || guard.dump_pprof()).await {
            Ok(Ok(bytes)) => HttpResponse::Ok()
                .content_type("application/octet-stream")
                .insert_header((
                    header::CONTENT_DISPOSITION,
                    "attachment; filename=\"heap.pb.gz\"",
                ))
                .body(bytes),
            Ok(Err(e)) => json_error(
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                "heap_dump_failed",
                format!("failed to dump jemalloc heap profile: {e}"),
            ),
            Err(e) => json_error(
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                "heap_dump_panicked",
                format!("heap profile task panicked: {e}"),
            ),
        }
    }

    #[cfg(not(all(feature = "profiling-heap", not(target_env = "msvc"))))]
    {
        json_error(
            actix_web::http::StatusCode::NOT_IMPLEMENTED,
            "heap_profiling_disabled",
            "Heap pprof profiling requires building with '--features profiling-heap' and starting with _RJEM_MALLOC_CONF=prof:true (use ?format=stats for lightweight memory stats)",
        )
    }
}

#[get("/debug/pprof/profile")]
async fn get_cpu_profile(query: web::Query<CpuProfileQuery>) -> impl Responder {
    let q = query.into_inner();
    capture_cpu_profile_response(q.seconds, q.frequency, q.format.as_deref()).await
}

#[get("/debug/pprof/heap")]
async fn get_heap_profile(query: web::Query<HeapProfileQuery>) -> impl Responder {
    let q = query.into_inner();
    capture_heap_profile_response(q.format.as_deref()).await
}

/// Registers Manager `/debug/pprof/profile` and `/debug/pprof/heap` routes.
pub fn configure_pprof_routes(cfg: &mut web::ServiceConfig) {
    cfg.service(get_cpu_profile).service(get_heap_profile);
}
