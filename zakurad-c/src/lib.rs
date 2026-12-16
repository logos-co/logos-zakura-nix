//! Zakura's node, run in-process with embedded `CompactTxStreamer` and JSON-RPC behind a C ABI.
//!
//! Every `const char*` returned is owned by the caller and released with `ZAKURAD_free`.

use std::{
    cell::RefCell,
    ffi::{c_char, CStr, CString},
    fs::OpenOptions,
    net::SocketAddr,
    panic::{catch_unwind, AssertUnwindSafe},
    ptr,
    sync::{
        atomic::{AtomicBool, AtomicI32, AtomicI64, AtomicU64, Ordering},
        Mutex, OnceLock,
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};

use prost::Message;
use serde::Deserialize;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use tonic::Code;
use tower::ServiceExt;
use zakura_chain::block::MAX_BLOCK_BYTES;
use zakura_state::{
    Config as StateConfig, PruneFinalizedStateOptions, ReadRequest, ReadResponse,
    StorageMode,
};
use zakurad::{
    application::build_version,
    config::ZakuradConfig,
    node::{run_with_services_ready, NodeServices},
};

mod gauges;
mod grpc;
mod lightwalletd;
mod rpc;

use lightwalletd::{server::LightwalletdRPC, BlockId};

pub const STOPPED: i32 = 0;
pub const STARTING: i32 = 1;
pub const RUNNING: i32 = 2;
pub const STOPPING: i32 = 3;
pub const FAILED: i32 = 4;

const RUNTIME_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(20);

static STATE: AtomicI32 = AtomicI32::new(STOPPED);
static LAST_ERROR: Mutex<String> = Mutex::new(String::new());
static LAST_STOP_MS: AtomicI64 = AtomicI64::new(-1);
static PRUNED: AtomicBool = AtomicBool::new(false);
static PRUNE_HEIGHT: AtomicI64 = AtomicI64::new(-1);
static TX_RETENTION: AtomicI64 = AtomicI64::new(-1);
static DISK_USAGE_BYTES: AtomicI64 = AtomicI64::new(-1);
static STORAGE_MODE: Mutex<String> = Mutex::new(String::new());
static P2P_STACK: Mutex<String> = Mutex::new(String::new());
static NODE: Mutex<Option<Node>> = Mutex::new(None);
static LIFECYCLE: Mutex<()> = Mutex::new(());
/// Set while an offline prune holds the state database; start refuses rather than wait it out.
static PRUNING: AtomicBool = AtomicBool::new(false);
static GLOBALS: OnceLock<Globals> = OnceLock::new();
static _GENERATION: AtomicU64 = AtomicU64::new(0);

thread_local! {
    static CALL_ERROR: RefCell<Option<String>> = const { RefCell::new(None) };
}

struct Node {
    thread: JoinHandle<()>,
    stop_tx: Option<oneshot::Sender<()>>,
    started: Instant,
    network: String,
    cache_dir: String,
    exposed: Exposed,
    storage_mode: String,
    tx_retention: i64,
    p2p_stack: String,
}

struct Globals {
    _verifier_rt: tokio::runtime::Runtime,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Options {
    config: String,
    log_file: Option<String>,
    log_filter: Option<String>,
    #[serde(default)]
    expose_rpc: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PruneOptions {
    config: String,
    tx_retention: Option<u32>,
    #[serde(default = "default_dry_run")]
    dry_run: bool,
}

fn default_dry_run() -> bool {
    true
}

#[derive(Clone, Default)]
struct Exposed {
    json_rpc: String,
    admin_rpc: String,
    indexer: String,
    health: String,
}

impl Exposed {
    fn of(config: &ZakuradConfig) -> Self {
        let addr = |a: Option<SocketAddr>| a.map(|a| a.to_string()).unwrap_or_default();
        Exposed {
            json_rpc: addr(config.rpc.listen_addr),
            admin_rpc: addr(config.rpc.admin_listen_addr),
            indexer: addr(config.rpc.indexer_listen_addr),
            health: addr(config.health.listen_addr),
        }
    }

    fn settings(&self) -> Vec<&'static str> {
        [
            ("rpc.listen_addr", &self.json_rpc),
            ("rpc.admin_listen_addr", &self.admin_rpc),
            ("rpc.indexer_listen_addr", &self.indexer),
            ("health.listen_addr", &self.health),
        ]
        .into_iter()
        .filter(|(_, addr)| !addr.is_empty())
        .map(|(name, _)| name)
        .collect()
    }

    fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "jsonRpc": self.json_rpc,
            "adminRpc": self.admin_rpc,
            "indexer": self.indexer,
            "health": self.health,
        })
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn set_error(msg: impl Into<String>) {
    *lock(&LAST_ERROR) = msg.into();
}

fn set_call_error(msg: String) {
    let _ = CALL_ERROR.try_with(|e| *e.borrow_mut() = Some(msg));
}

fn clear_call_error() {
    let _ = CALL_ERROR.try_with(|e| e.borrow_mut().take());
}

fn panic_message(p: &(dyn std::any::Any + Send)) -> String {
    if let Some(s) = p.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = p.downcast_ref::<String>() {
        s.clone()
    } else {
        "panic with a non-string payload".into()
    }
}

fn to_c(s: String) -> *const c_char {
    CString::new(s.replace('\0', " "))
        .map(|c| c.into_raw() as *const c_char)
        .unwrap_or(ptr::null())
}

fn init_globals(opts: &Options) -> Result<(), String> {
    if GLOBALS.get().is_some() {
        return Ok(());
    }
    if let Some(path) = &opts.log_file {
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .map_err(|e| format!("log file {path}: {e}"))?;
        let filter = opts.log_filter.clone().unwrap_or_else(|| "info".into());
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::new(filter))
            .with_writer(Mutex::new(file))
            .with_ansi(false)
            .try_init();
    }
    let _ = metrics::set_global_recorder(gauges::Recorder);
    let threads = std::thread::available_parallelism().map_or(4, |n| n.get());
    let _ = rayon::ThreadPoolBuilder::new()
        .num_threads(threads)
        .thread_name(|i| format!("zakura-rayon-{i}"))
        .panic_handler(|p| {
            set_error(format!(
                "panic in a verification job: {}",
                panic_message(&*p)
            ))
        })
        .build_global();
    let verifier_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("zakura-verifiers")
        .enable_all()
        .build()
        .map_err(|e| format!("verifier runtime: {e}"))?;
    verifier_rt.block_on(async { zakura_consensus::init_batch_verifiers() });
    let _ = GLOBALS.set(Globals {
        _verifier_rt: verifier_rt,
    });
    Ok(())
}

fn validate(config: &ZakuradConfig, expose_rpc: bool) -> Result<Exposed, String> {
    if config.state.debug_stop_at_height.is_some() {
        return Err("state.debug_stop_at_height exits the process; refused".into());
    }
    if config.zcashd_compat.enabled {
        return Err("zcashd_compat runs a zcashd process; refused".into());
    }
    if let Some(err) = config
        .state
        .validate_storage_mode(&config.network.network)
        .err()
    {
        return Err(format!("invalid state.storage_mode: {err}"));
    }
    let exposed = Exposed::of(config);
    let settings = exposed.settings();
    if !settings.is_empty() && !expose_rpc {
        return Err(format!(
            "{}: a TCP server any local process can reach; refused unless the options set \"exposeRpc\": true",
            settings.join(", ")
        ));
    }
    Ok(exposed)
}

fn describe_storage_mode(state: &StateConfig) -> (String, bool, i64) {
    match &state.storage_mode {
        StorageMode::Archive => ("archive".to_string(), false, -1),
        StorageMode::Pruned(cfg) => ("pruned".to_string(), true, i64::from(cfg.tx_retention)),
    }
}

fn describe_p2p_stack(config: &ZakuradConfig) -> String {
    match config.network.p2p_stack.resolve(&config.network.network) {
        zakura_network::P2pStack::Legacy => "legacy".to_string(),
        zakura_network::P2pStack::Zakura => "zakura".to_string(),
        zakura_network::P2pStack::Dual => "dual".to_string(),
        zakura_network::P2pStack::Default => "legacy".to_string(),
    }
}

fn start(options_json: *const c_char) -> Result<(), String> {
    if options_json.is_null() {
        return Err("options are null".into());
    }
    let raw = unsafe { CStr::from_ptr(options_json) }
        .to_str()
        .map_err(|e| format!("options are not UTF-8: {e}"))?;
    let opts: Options = serde_json::from_str(raw).map_err(|e| format!("options: {e}"))?;
    let config: ZakuradConfig = toml::from_str(&opts.config).map_err(|e| format!("config: {e}"))?;
    let exposed = validate(&config, opts.expose_rpc)?;

    if PRUNING.load(Ordering::SeqCst) {
        return Err("an offline prune is running on the state database".into());
    }
    let _lifecycle = lock(&LIFECYCLE);
    {
        let mut node = lock(&NODE);
        if node.as_ref().is_some_and(|n| !n.thread.is_finished()) {
            return Err("a node is already running in this process".into());
        }
        if let Some(finished) = node.take() {
            let _ = finished.thread.join();
        }
    }
    init_globals(&opts)?;
    let settings = exposed.settings();
    if !settings.is_empty() {
        tracing::warn!(
            "exposeRpc: serving {} over TCP, reachable by any local process",
            settings.join(", ")
        );
    }

    zakura_chain::shutdown::clear_shutting_down();
    gauges::reset();
    let (storage_mode, is_pruned, tx_retention) = describe_storage_mode(&config.state);
    let p2p_stack = describe_p2p_stack(&config);
    PRUNED.store(is_pruned, Ordering::SeqCst);
    PRUNE_HEIGHT.store(-1, Ordering::SeqCst);
    TX_RETENTION.store(tx_retention, Ordering::SeqCst);
    DISK_USAGE_BYTES.store(-1, Ordering::SeqCst);
    *lock(&STORAGE_MODE) = storage_mode.clone();
    *lock(&P2P_STACK) = p2p_stack.clone();

    set_error("");
    STATE.store(STARTING, Ordering::SeqCst);
    let (stop_tx, stop_rx) = oneshot::channel();
    let network = config.network.network.to_string();
    let cache_dir = config.state.cache_dir.display().to_string();
    let thread = std::thread::Builder::new()
        .name("zakurad-node".into())
        .spawn(move || node_main(config, stop_rx))
        .map_err(|e| {
            set_error(format!("node thread: {e}"));
            STATE.store(FAILED, Ordering::SeqCst);
            format!("node thread: {e}")
        })?;
    *lock(&NODE) = Some(Node {
        thread,
        stop_tx: Some(stop_tx),
        started: Instant::now(),
        network,
        cache_dir,
        exposed,
        storage_mode,
        tx_retention,
        p2p_stack,
    });
    Ok(())
}

fn close_endpoints() {
    grpc::close();
    rpc::close();
}

async fn poll_state_stats(read_state: zakura_state::ReadStateService, shutdown: CancellationToken) {
    loop {
        if let Ok(ReadResponse::PruningInfo {
            pruned,
            prune_height,
        }) = read_state.clone().oneshot(ReadRequest::PruningInfo).await
        {
            PRUNED.store(pruned, Ordering::SeqCst);
            PRUNE_HEIGHT.store(
                prune_height.map_or(-1, |h| i64::from(h.0)),
                Ordering::SeqCst,
            );
        }
        if let Ok(ReadResponse::UsageInfo(bytes)) =
            read_state.clone().oneshot(ReadRequest::UsageInfo).await
        {
            DISK_USAGE_BYTES.store(i64::try_from(bytes).unwrap_or(-1), Ordering::SeqCst);
        }
        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = tokio::time::sleep(Duration::from_secs(2)) => {}
        }
    }
}

fn node_main(config: ZakuradConfig, stop_rx: oneshot::Receiver<()>) {
    let outcome = catch_unwind(AssertUnwindSafe(move || -> Result<(), String> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_name("zakurad-node")
            .build()
            .map_err(|e| format!("node runtime: {e}"))?;
        let handle = rt.handle().clone();
        let rpc_handle = handle.clone();
        let regtest = config.network.network.is_regtest();
        let max_response_body_size = config
            .rpc
            .max_response_body_size
            .max((MAX_BLOCK_BYTES as usize) * 2 + 1024);

        let shutdown = CancellationToken::new();
        let stop_shutdown = shutdown.clone();
        let stats_shutdown = shutdown.clone();
        let (ready_tx, ready_rx) = oneshot::channel::<NodeServices>();

        let outcome = rt.block_on(async move {
            let local = tokio::task::LocalSet::new();
            let ready_task = tokio::spawn(async move {
                if let Ok(services) = ready_rx.await {
                    let in_mem_rpc =
                        match zakura_rpc::node::in_memory_rpc_service(
                            &services.rpc_impl,
                            max_response_body_size,
                        ) {
                            Ok(svc) => svc,
                            Err(e) => {
                                set_error(format!("in-memory RPC init: {e}"));
                                return;
                            }
                        };
                    let lwd_service = LightwalletdRPC {
                        rpc: services.rpc_impl.clone(),
                        read_state: services.read_state.clone(),
                        mempool: services.mempool.clone(),
                        latest_chain_tip: services.latest_chain_tip.clone(),
                        network: services.network.clone(),
                    }
                    .into_boxed_service();
                    rpc::open(in_mem_rpc, rpc_handle, regtest);
                    if STATE
                        .compare_exchange(STARTING, RUNNING, Ordering::SeqCst, Ordering::SeqCst)
                        .is_ok()
                    {
                        grpc::open(lwd_service, handle.clone());
                        let _ = std::thread::Builder::new()
                            .name("zakurad-seed".into())
                            .spawn(seed_tip);
                        handle.spawn(poll_state_stats(
                            services.read_state.clone(),
                            stats_shutdown,
                        ));
                    }
                }
            });

            let stop_task = tokio::spawn(async move {
                let _ = stop_rx.await;
                stop_shutdown.cancel();
            });

            let res = local
                .run_until(run_with_services_ready(
                    config,
                    Vec::new(),
                    shutdown.clone(),
                    ready_tx,
                ))
                .await;
            shutdown.cancel();
            let _ = ready_task.await;
            stop_task.abort();
            res
        });

        close_endpoints();
        rt.shutdown_timeout(RUNTIME_SHUTDOWN_TIMEOUT);
        if STATE.load(Ordering::SeqCst) == STOPPING {
            return Ok(());
        }
        match outcome {
            Ok(()) => Err("the node exited on its own".into()),
            Err(e) => Err(format!("{e:#}")),
        }
    }));
    close_endpoints();
    let state = match outcome {
        Ok(Ok(())) => STOPPED,
        Ok(Err(e)) => {
            set_error(e);
            FAILED
        }
        Err(p) => {
            set_error(format!("node panicked: {}", panic_message(&*p)));
            FAILED
        }
    };
    STATE.store(state, Ordering::SeqCst);
}

fn stop() {
    let _lifecycle = lock(&LIFECYCLE);
    let Some(mut node) = lock(&NODE).take() else {
        return;
    };
    let t0 = Instant::now();
    let _ = STATE.compare_exchange(RUNNING, STOPPING, Ordering::SeqCst, Ordering::SeqCst);
    let _ = STATE.compare_exchange(STARTING, STOPPING, Ordering::SeqCst, Ordering::SeqCst);
    close_endpoints();
    zakura_chain::shutdown::set_shutting_down();
    if let Some(tx) = node.stop_tx.take() {
        let _ = tx.send(());
    }
    let _ = node.thread.join();
    LAST_STOP_MS.store(t0.elapsed().as_millis() as i64, Ordering::SeqCst);
}

fn state_name(s: i32) -> &'static str {
    match s {
        STOPPED => "stopped",
        STARTING => "starting",
        RUNNING => "running",
        STOPPING => "stopping",
        FAILED => "failed",
        _ => "unknown",
    }
}

fn version() -> String {
    format!(
        "zakurad {} in-process, zakurad_c {}",
        build_version(),
        env!("CARGO_PKG_VERSION")
    )
}

fn seed_tip() {
    const LATEST_BLOCK: &str = "/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetLatestBlock";
    let reply = grpc::call(LATEST_BLOCK, vec![0; 5]);
    let body = &reply.body;
    let message = (reply.code == 0 && body.len() >= 5)
        .then(|| body.get(5..5 + u32::from_be_bytes([body[1], body[2], body[3], body[4]]) as usize))
        .flatten();
    if let Some(id) = message.and_then(|m| BlockId::decode(m).ok()) {
        gauges::TIP.seed(id.height as f64);
    }
}

fn status() -> String {
    let state = STATE.load(Ordering::SeqCst);
    let live = matches!(state, STARTING | RUNNING | STOPPING);
    let (uptime, network, cache_dir, exposed, storage_mode, tx_retention, p2p_stack) = lock(&NODE)
        .as_ref()
        .map(|n| {
            (
                n.started.elapsed().as_secs(),
                n.network.clone(),
                n.cache_dir.clone(),
                n.exposed.clone(),
                n.storage_mode.clone(),
                n.tx_retention,
                n.p2p_stack.clone(),
            )
        })
        .unwrap_or_else(|| {
            (
                0,
                String::new(),
                String::new(),
                Exposed::default(),
                lock(&STORAGE_MODE).clone(),
                TX_RETENTION.load(Ordering::SeqCst),
                lock(&P2P_STACK).clone(),
            )
        });
    let (uptime, exposed) = if live {
        (uptime, exposed)
    } else {
        (0, Exposed::default())
    };
    let pruned = PRUNED.load(Ordering::SeqCst);
    let prune_height = PRUNE_HEIGHT.load(Ordering::SeqCst);
    let lowest_retained = if pruned {
        if prune_height >= 0 {
            prune_height + 1
        } else {
            1
        }
    } else {
        -1
    };
    serde_json::json!({
        "state": state_name(state),
        "network": network,
        "uptimeSecs": uptime,
        "cacheDir": cache_dir,
        "height": gauges::TIP.get(),
        "finalizedHeight": gauges::FINALIZED.get(),
        "estimatedHeight": gauges::NETWORK_TIP.get(),
        "peers": gauges::PEERS.get(),
        "rpcExposed": exposed.json(),
        "storageMode": storage_mode,
        "pruned": pruned,
        "pruneHeight": prune_height,
        "txRetention": tx_retention,
        "lowestRetainedHeight": lowest_retained,
        "diskUsageBytes": DISK_USAGE_BYTES.load(Ordering::SeqCst),
        "p2pStack": p2p_stack,
        "lastStopMs": LAST_STOP_MS.load(Ordering::SeqCst),
        "version": version(),
        "lastError": lock(&LAST_ERROR).clone(),
    })
    .to_string()
}

fn prune_state_impl(options_json: *const c_char) -> Result<serde_json::Value, String> {
    struct Pruning;
    impl Drop for Pruning {
        fn drop(&mut self) {
            PRUNING.store(false, Ordering::SeqCst);
        }
    }
    if PRUNING.swap(true, Ordering::SeqCst) {
        return Err("an offline prune is already running".into());
    }
    let _pruning = Pruning;
    // Held for the whole prune, so no start or stop runs on the database meanwhile.
    let _lifecycle = lock(&LIFECYCLE);
    if STATE.load(Ordering::SeqCst) != STOPPED {
        return Err("offline pruning requires ZAKURAD_state() == ZAKURAD_STOPPED".into());
    }
    if options_json.is_null() {
        return Err("options are null".into());
    }
    let raw = unsafe { CStr::from_ptr(options_json) }
        .to_str()
        .map_err(|e| format!("options are not UTF-8: {e}"))?;
    let opts: PruneOptions = serde_json::from_str(raw).map_err(|e| format!("options: {e}"))?;
    let mut config: ZakuradConfig =
        toml::from_str(&opts.config).map_err(|e| format!("config: {e}"))?;
    if let Some(retention) = opts.tx_retention {
        config.state.storage_mode =
            StorageMode::Pruned(zakura_state::PruningConfig { tx_retention: retention });
    }
    config
        .state
        .validate_storage_mode(&config.network.network)
        .map_err(|e| format!("{e}"))?;
    let tx_retention = config
        .state
        .pruning_config()
        .ok_or_else(|| "storage_mode must be pruned or txRetention specified".to_string())?
        .tx_retention;
    let state_cfg = config.mirrored_state_config();
    let prune_opts = PruneFinalizedStateOptions { tx_retention };
    let summary = if opts.dry_run {
        zakura_state::preview_prune_finalized_state(state_cfg, &config.network.network, prune_opts)
    } else {
        zakura_state::prune_finalized_state(state_cfg, &config.network.network, prune_opts)
    }
    .map_err(|e| format!("{e:#}"))?;
    Ok(serde_json::json!({
        "ok": true,
        "dryRun": opts.dry_run,
        "tipHeight": summary.tip.0 .0,
        "tipHash": summary.tip.1.to_string(),
        "txRetention": summary.tx_retention,
        "previousLowestRetainedHeight": summary
            .previous_lowest_retained_height
            .map_or(-1, |h| i64::from(h.0)),
        "newLowestRetainedHeight": summary
            .new_lowest_retained_height
            .map_or(-1, |h| i64::from(h.0)),
        "prunedHeightCount": summary.pruned_height_count,
    }))
}

#[no_mangle]
pub extern "C" fn ZAKURAD_start(options_json: *const c_char) -> i32 {
    clear_call_error();
    match catch_unwind(AssertUnwindSafe(|| start(options_json))) {
        Ok(Ok(())) => 0,
        Ok(Err(e)) => {
            set_call_error(e);
            1
        }
        Err(p) => {
            let e = format!("start panicked: {}", panic_message(&*p));
            set_error(e.clone());
            set_call_error(e);
            STATE.store(FAILED, Ordering::SeqCst);
            2
        }
    }
}

#[no_mangle]
pub extern "C" fn ZAKURAD_stop() {
    clear_call_error();
    if let Err(p) = catch_unwind(stop) {
        set_error(format!("stop panicked: {}", panic_message(&*p)));
    }
}

#[no_mangle]
pub extern "C" fn ZAKURAD_state() -> i32 {
    clear_call_error();
    STATE.load(Ordering::SeqCst)
}

#[no_mangle]
pub extern "C" fn ZAKURAD_status_json() -> *const c_char {
    clear_call_error();
    to_c(
        catch_unwind(status).unwrap_or_else(|p| {
            format!("{{\"error\":\"status panicked: {}\"}}", panic_message(&*p))
        }),
    )
}

#[no_mangle]
pub extern "C" fn ZAKURAD_last_error() -> *const c_char {
    let call = CALL_ERROR.try_with(|e| e.borrow().clone()).ok().flatten();
    to_c(call.unwrap_or_else(|| lock(&LAST_ERROR).clone()))
}

#[no_mangle]
pub extern "C" fn ZAKURAD_version() -> *const c_char {
    clear_call_error();
    to_c(catch_unwind(version).unwrap_or_else(|_| "unknown".into()))
}

#[no_mangle]
pub extern "C" fn ZAKURAD_free(s: *const c_char) {
    if !s.is_null() {
        drop(unsafe { CString::from_raw(s as *mut c_char) });
    }
}

fn grpc_call(
    path: *const c_char,
    body: *const u8,
    body_len: usize,
    out: *mut *mut u8,
    out_len: *mut usize,
) -> grpc::Reply {
    if out.is_null() || out_len.is_null() {
        return grpc::Reply::error(Code::InvalidArgument, "out and out_len must not be null");
    }
    unsafe {
        *out = ptr::null_mut();
        *out_len = 0;
    }
    if path.is_null() {
        return grpc::Reply::error(Code::InvalidArgument, "path is null");
    }
    let Ok(path) = unsafe { CStr::from_ptr(path) }.to_str() else {
        return grpc::Reply::error(Code::InvalidArgument, "path is not UTF-8");
    };
    let body = match (body.is_null(), body_len) {
        (_, 0) => Vec::new(),
        (true, _) => return grpc::Reply::error(Code::InvalidArgument, "body is null"),
        (false, n) => unsafe { std::slice::from_raw_parts(body, n) }.to_vec(),
    };
    let mut reply = grpc::call(path, body);
    if !reply.body.is_empty() {
        let bytes = std::mem::take(&mut reply.body).into_boxed_slice();
        unsafe {
            *out_len = bytes.len();
            *out = Box::into_raw(bytes).cast::<u8>();
        }
    }
    reply
}

#[no_mangle]
pub extern "C" fn ZAKURAD_grpc(
    path: *const c_char,
    body: *const u8,
    body_len: usize,
    out: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    clear_call_error();
    let reply = catch_unwind(AssertUnwindSafe(|| {
        grpc_call(path, body, body_len, out, out_len)
    }))
    .unwrap_or_else(|p| {
        grpc::Reply::error(
            Code::Internal,
            format!("call panicked: {}", panic_message(&*p)),
        )
    });
    if reply.code != 0 {
        set_call_error(reply.message);
    }
    reply.code
}

#[no_mangle]
pub extern "C" fn ZAKURAD_free_bytes(p: *mut u8, len: usize) {
    if !p.is_null() && len > 0 {
        drop(unsafe { Box::from_raw(std::ptr::slice_from_raw_parts_mut(p, len)) });
    }
}

#[no_mangle]
pub extern "C" fn ZAKURAD_rpc(method: *const c_char, params_json: *const c_char) -> *const c_char {
    clear_call_error();
    if method.is_null() {
        return to_c(rpc::refusal(-32600, "method is null"));
    }
    let Ok(method) = unsafe { CStr::from_ptr(method) }.to_str() else {
        return to_c(rpc::refusal(-32600, "method is not UTF-8"));
    };
    let params = if params_json.is_null() {
        None
    } else {
        match unsafe { CStr::from_ptr(params_json) }.to_str() {
            Ok(s) => Some(s),
            Err(_) => return to_c(rpc::refusal(-32600, "params are not UTF-8")),
        }
    };
    let starting = STATE.load(Ordering::SeqCst) == STARTING;
    let out = catch_unwind(AssertUnwindSafe(|| rpc::call(method, params, starting)))
        .unwrap_or_else(|p| rpc::refusal(-32603, &format!("rpc panicked: {}", panic_message(&*p))));
    to_c(out)
}

#[no_mangle]
pub extern "C" fn ZAKURAD_prune_state(options_json: *const c_char) -> *const c_char {
    clear_call_error();
    let out = match catch_unwind(AssertUnwindSafe(|| prune_state_impl(options_json))) {
        Ok(Ok(v)) => v.to_string(),
        Ok(Err(e)) => {
            set_call_error(e.clone());
            serde_json::json!({ "ok": false, "error": e }).to_string()
        }
        Err(p) => {
            let e = format!("prune panicked: {}", panic_message(&*p));
            set_call_error(e.clone());
            serde_json::json!({ "ok": false, "error": e }).to_string()
        }
    };
    to_c(out)
}
