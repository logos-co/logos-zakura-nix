//! Smoke test for libzakurad_c: loads the library, runs a regtest node and calls its
//! lightwalletd service in memory, then over TCP with `exposeRpc`.
//!
//! Usage: zakurad-c-smoke <path to libzakurad_c>
//!        zakurad-c-smoke <path to libzakurad_c> serve <zakurad.toml>
//! `serve` runs a node from that config, RPC servers open, until SIGTERM or SIGINT: a regtest
//! chain for wallet tests, without a zebrad build of its own.

use std::{
    ffi::{c_char, c_int, c_void, CStr, CString},
    io::{Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::Path,
    process::ExitCode,
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant},
};

use prost::Message;

#[allow(clippy::all, dead_code, missing_docs)]
mod wire {
    tonic::include_proto!("cash.z.wallet.sdk.rpc");
}

use wire::{
    BlockId, BlockRange, ChainSpec,
    CompactBlock, Empty, LightdInfo,
};

const SERVICE: &str = "/cash.z.wallet.sdk.rpc.CompactTxStreamer";
const STOPPED: c_int = 0;
const RUNNING: c_int = 2;
const FAILED: c_int = 4;
const NOT_FOUND: c_int = 5;
const UNIMPLEMENTED: c_int = 12;
const UNAVAILABLE: c_int = 14;
const STOP_BUDGET: Duration = Duration::from_secs(10);
/// Zebra names every chain but Mainnet "test", as its getblockchaininfo does.
const CHAIN_NAME: &str = "test";
/// Regtest's genesis block hash, in display order.
const REGTEST_GENESIS: &str = "029f11d80ef9765602235e1bc9727e3eb6ba20839319f761fee920d63401e327";
/// Zebra's own deterministic Regtest miner address (secret key 1).
const MINER: &str = "tmLPctKo9j49rtCSKpwEBpLBeykiTGomGQs";

struct Lib {
    start: unsafe extern "C" fn(*const c_char) -> c_int,
    stop: unsafe extern "C" fn(),
    state: unsafe extern "C" fn() -> c_int,
    status_json: unsafe extern "C" fn() -> *const c_char,
    last_error: unsafe extern "C" fn() -> *const c_char,
    free: unsafe extern "C" fn(*const c_char),
    version: unsafe extern "C" fn() -> *const c_char,
    grpc: unsafe extern "C" fn(*const c_char, *const u8, usize, *mut *mut u8, *mut usize) -> c_int,
    free_bytes: unsafe extern "C" fn(*mut u8, usize),
    rpc: unsafe extern "C" fn(*const c_char, *const c_char) -> *const c_char,
    prune_state: unsafe extern "C" fn(*const c_char) -> *const c_char,
}

#[cfg(unix)]
mod loader {
    use std::ffi::{c_void, CStr, CString};

    pub fn open(path: &str) -> Result<*mut c_void, String> {
        let c_path = CString::new(path).map_err(|e| e.to_string())?;
        let h = unsafe { libc::dlopen(c_path.as_ptr(), libc::RTLD_NOW | libc::RTLD_LOCAL) };
        if h.is_null() {
            let e = unsafe { libc::dlerror() };
            let why = if e.is_null() {
                String::new()
            } else {
                unsafe { CStr::from_ptr(e) }.to_string_lossy().into_owned()
            };
            return Err(format!("dlopen {path}: {why}"));
        }
        Ok(h)
    }

    pub fn symbol(handle: *mut c_void, name: &CStr) -> *mut c_void {
        unsafe { libc::dlsym(handle, name.as_ptr()) }
    }
}

#[cfg(windows)]
mod loader {
    use std::ffi::{c_char, c_void, CStr, CString};

    #[link(name = "kernel32")]
    extern "system" {
        fn LoadLibraryA(name: *const c_char) -> *mut c_void;
        fn GetProcAddress(module: *mut c_void, name: *const c_char) -> *mut c_void;
        fn GetLastError() -> u32;
    }

    pub fn open(path: &str) -> Result<*mut c_void, String> {
        let c_path = CString::new(path).map_err(|e| e.to_string())?;
        let h = unsafe { LoadLibraryA(c_path.as_ptr()) };
        if h.is_null() {
            return Err(format!("LoadLibrary {path}: error {}", unsafe { GetLastError() }));
        }
        Ok(h)
    }

    pub fn symbol(handle: *mut c_void, name: &CStr) -> *mut c_void {
        unsafe { GetProcAddress(handle, name.as_ptr()) }
    }
}

/// Looks `name` up in `handle` as a `T`, which must be the function's real pointer type.
unsafe fn symbol<T>(handle: *mut c_void, name: &str) -> Result<T, String> {
    let c_name = CString::new(name).unwrap();
    let s = loader::symbol(handle, &c_name);
    if s.is_null() {
        return Err(format!("{name} is not exported"));
    }
    assert_eq!(std::mem::size_of::<T>(), std::mem::size_of::<*mut c_void>());
    Ok(unsafe { std::mem::transmute_copy::<*mut c_void, T>(&s) })
}

impl Lib {
    fn load(path: &str) -> Result<Lib, String> {
        let h = loader::open(path)?;
        unsafe {
            Ok(Lib {
                start: symbol(h, "ZAKURAD_start")?,
                stop: symbol(h, "ZAKURAD_stop")?,
                state: symbol(h, "ZAKURAD_state")?,
                status_json: symbol(h, "ZAKURAD_status_json")?,
                last_error: symbol(h, "ZAKURAD_last_error")?,
                free: symbol(h, "ZAKURAD_free")?,
                version: symbol(h, "ZAKURAD_version")?,
                grpc: symbol(h, "ZAKURAD_grpc")?,
                free_bytes: symbol(h, "ZAKURAD_free_bytes")?,
                rpc: symbol(h, "ZAKURAD_rpc")?,
                prune_state: symbol(h, "ZAKURAD_prune_state")?,
            })
        }
    }

    fn take(&self, s: *const c_char) -> String {
        let text = unsafe { CStr::from_ptr(s) }.to_string_lossy().into_owned();
        unsafe { (self.free)(s) };
        text
    }

    fn version(&self) -> String {
        self.take(unsafe { (self.version)() })
    }

    fn last_error(&self) -> String {
        self.take(unsafe { (self.last_error)() })
    }

    fn state(&self) -> c_int {
        unsafe { (self.state)() }
    }

    fn prune_state(&self, opts_json: &str) -> serde_json::Value {
        let c = CString::new(opts_json).unwrap();
        let raw = unsafe { self.take((self.prune_state)(c.as_ptr())) };
        serde_json::from_str(&raw).unwrap_or_else(|e| panic!("bad prune_state JSON {raw}: {e}"))
    }

    fn status(&self) -> serde_json::Value {
        serde_json::from_str(&self.take(unsafe { (self.status_json)() })).expect("status is JSON")
    }

    fn start(&self, options: &str) -> Result<(), String> {
        let c = CString::new(options).unwrap();
        match unsafe { (self.start)(c.as_ptr()) } {
            0 => Ok(()),
            rc => Err(format!("start returned {rc}: {}", self.last_error())),
        }
    }

    /// Stops the node and returns how long the stop took.
    fn stop(&self) -> Result<Duration, String> {
        let t0 = Instant::now();
        unsafe { (self.stop)() };
        let took = t0.elapsed();
        ensure(took <= STOP_BUDGET, format!("stop took {took:?}"))?;
        ensure(
            self.state() == STOPPED,
            format!("state {} after stop", self.state()),
        )?;
        Ok(took)
    }

    /// One in-memory call: the grpc-status, the response frames, and the error message.
    fn call(&self, method: &str, request: &impl Message) -> (c_int, Vec<u8>, String) {
        let path = CString::new(format!("{SERVICE}/{method}")).unwrap();
        let body = frame(request);
        let (mut out, mut out_len) = (std::ptr::null_mut(), 0usize);
        let code = unsafe {
            (self.grpc)(
                path.as_ptr(),
                body.as_ptr(),
                body.len(),
                &mut out,
                &mut out_len,
            )
        };
        let bytes = if out.is_null() {
            Vec::new()
        } else {
            unsafe { std::slice::from_raw_parts(out, out_len) }.to_vec()
        };
        unsafe { (self.free_bytes)(out, out_len) };
        let message = if code == 0 {
            String::new()
        } else {
            self.last_error()
        };
        (code, bytes, message)
    }

    /// One in-memory JSON-RPC call, as `{"result":...,"error":...}`.
    fn rpc(&self, method: &str, params: &str) -> serde_json::Value {
        let method = CString::new(method).unwrap();
        let params = CString::new(params).unwrap();
        let reply = self.take(unsafe { (self.rpc)(method.as_ptr(), params.as_ptr()) });
        serde_json::from_str(&reply).expect("the reply is JSON")
    }

    /// A call that must succeed; its `result`.
    fn rpc_ok(&self, method: &str, params: &str) -> Result<serde_json::Value, String> {
        let reply = self.rpc(method, params);
        ensure(reply["error"].is_null(), format!("{method}: {reply}"))?;
        Ok(reply["result"].clone())
    }

    /// A call that must fail with `code`; its message.
    fn rpc_refused(&self, method: &str, params: &str, code: i64) -> Result<String, String> {
        let reply = self.rpc(method, params);
        ensure(
            reply["result"].is_null() && reply["error"]["code"] == code,
            format!("{method} {params}: {reply}, expected code {code}"),
        )?;
        Ok(reply["error"]["message"].as_str().unwrap_or_default().to_owned())
    }

    fn unary<T: Message + Default>(
        &self,
        method: &str,
        request: &impl Message,
    ) -> Result<T, String> {
        let (code, bytes, message) = self.call(method, request);
        ensure(
            code == 0,
            format!("{method}: grpc-status {code}: {message}"),
        )?;
        decode_one(method, &bytes)
    }
}

fn decode_one<T: Message + Default>(method: &str, bytes: &[u8]) -> Result<T, String> {
    match unframe(bytes)?.as_slice() {
        [one] => T::decode(*one).map_err(|e| format!("{method}: {e}")),
        frames => Err(format!("{method}: {} messages, expected 1", frames.len())),
    }
}

/// A gRPC frame: uncompressed, big-endian length, then the message.
fn frame(message: &impl Message) -> Vec<u8> {
    let bytes = message.encode_to_vec();
    let mut out = vec![0];
    out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    out.extend_from_slice(&bytes);
    out
}

fn unframe(mut bytes: &[u8]) -> Result<Vec<&[u8]>, String> {
    let mut frames = Vec::new();
    while !bytes.is_empty() {
        ensure(bytes.len() >= 5 && bytes[0] == 0, "malformed gRPC frame")?;
        let n = u32::from_be_bytes(bytes[1..5].try_into().unwrap()) as usize;
        ensure(bytes.len() >= 5 + n, "truncated gRPC frame")?;
        frames.push(&bytes[5..5 + n]);
        bytes = &bytes[5 + n..];
    }
    Ok(frames)
}

fn ensure(ok: bool, why: impl Into<String>) -> Result<(), String> {
    if ok {
        Ok(())
    } else {
        Err(why.into())
    }
}

/// Options for a regtest node in `dir`; with `tcp`, it also serves lightwalletd and
/// JSON-RPC on those ports, and mines to a fixed address.
fn options_with_storage(
    dir: &Path,
    rpc_port: Option<u16>,
    expose_rpc: bool,
    pruned: Option<u32>,
) -> String {
    let quote = |p: &Path| serde_json::to_string(&p.display().to_string()).unwrap();
    let storage = match pruned {
        Some(ret) => format!("storage_mode = {{ pruned = {{ tx_retention = {ret} }} }}\n"),
        None => "storage_mode = \"archive\"\n".to_string(),
    };
    let mut config = format!(
        "[network]\nnetwork = \"Regtest\"\nlisten_addr = \"127.0.0.1:0\"\ncache_dir = false\np2p_stack = \"legacy\"\n\n\
         [state]\ncache_dir = {}\n{storage}",
        quote(&dir.join("state"))
    );
    if let Some(json_rpc) = rpc_port {
        config += &format!(
            "\n[rpc]\nlisten_addr = \"127.0.0.1:{json_rpc}\"\n\
             enable_cookie_auth = false\ncookie_dir = {}\n\n[mining]\nminer_address = \"{MINER}\"\n",
            quote(dir)
        );
    }
    let mut options = serde_json::json!({
        "config": config,
        "logFile": dir.join("zakurad.log").display().to_string(),
        "logFilter": "info",
    });
    if expose_rpc {
        options["exposeRpc"] = true.into();
    }
    options.to_string()
}

/// One JSON-RPC call over HTTP/1.1.
fn json_rpc(
    port: u16,
    method: &str,
    params: serde_json::Value,
) -> Result<serde_json::Value, String> {
    let body = serde_json::json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params })
        .to_string();
    let mut stream =
        TcpStream::connect(("127.0.0.1", port)).map_err(|e| format!("{method}: {e}"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(60)))
        .map_err(|e| e.to_string())?;
    write!(
        stream,
        "POST / HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .map_err(|e| e.to_string())?;
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .map_err(|e| format!("{method}: {e}"))?;
    let json = response.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    let reply: serde_json::Value =
        serde_json::from_str(json).map_err(|e| format!("{method}: {e}: {response}"))?;
    match reply.get("error") {
        Some(e) if !e.is_null() => Err(format!("{method}: {e}")),
        _ => Ok(reply["result"].clone()),
    }
}

/// GetBlockRange for `start..=end`: its grpc-status and message, and the heights of the
/// blocks in its frames.
fn block_range(lib: &Lib, start: u64, end: u64) -> Result<(c_int, String, Vec<u64>), String> {
    let id = |height| {
        Some(BlockId {
            height,
            hash: vec![],
        })
    };
    let (code, bytes, message) = lib.call(
        "GetBlockRange",
        &BlockRange {
            start: id(start),
            end: id(end),
        },
    );
    let heights = unframe(&bytes)?
        .into_iter()
        .map(|f| {
            CompactBlock::decode(f)
                .map(|b| b.height)
                .map_err(|e| e.to_string())
        })
        .collect::<Result<_, _>>()?;
    Ok((code, message, heights))
}

fn wait_height(lib: &Lib, want: i64) -> Result<(), String> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let height = lib.status()["height"].as_i64().unwrap_or(-1);
        if height == want {
            return Ok(());
        }
        if Instant::now() > deadline {
            return Err(format!("status height {height} after a restart, want {want}"));
        }
        thread::sleep(Duration::from_millis(50));
    }
}

fn wait_running(lib: &Lib) -> Result<(), String> {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        match lib.state() {
            RUNNING => return Ok(()),
            FAILED => return Err(format!("node failed: {}", lib.status()["lastError"])),
            _ if Instant::now() > deadline => return Err("node not running after 120 s".into()),
            _ => thread::sleep(Duration::from_millis(50)),
        }
    }
}

/// The service is handed over before the regtest genesis block is committed.
fn wait_tip(lib: &Lib) -> Result<BlockId, String> {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let (code, bytes, message) = lib.call("GetLatestBlock", &ChainSpec {});
        if code != UNAVAILABLE || Instant::now() > deadline {
            ensure(
                code == 0,
                format!("GetLatestBlock: grpc-status {code}: {message}"),
            )?;
            return decode_one("GetLatestBlock", &bytes);
        }
        thread::sleep(Duration::from_millis(100));
    }
}

/// A block hash as Zebra displays it: byte-reversed hex.
fn display_hash(hash: &[u8]) -> String {
    hash.iter().rev().map(|b| format!("{b:02x}")).collect()
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn run(lib: &Lib, dir: &Path) -> Result<(), String> {
    // 1. In memory, with no TCP server.
    lib.start(&options_with_storage(dir, None, false, None))?;
    wait_running(lib)?;
    let tip = wait_tip(lib)?;
    let info: LightdInfo = lib.unary("GetLightdInfo", &Empty {})?;
    ensure(
        info.chain_name == CHAIN_NAME,
        format!("chain {:?}, expected {CHAIN_NAME:?}", info.chain_name),
    )?;
    let genesis = display_hash(&tip.hash);
    ensure(
        tip.height == 0 && genesis == REGTEST_GENESIS,
        format!("tip {} {genesis}, expected Regtest's genesis", tip.height),
    )?;
    let block: CompactBlock = lib.unary(
        "GetBlock",
        &BlockId {
            height: 0,
            hash: tip.hash.clone(),
        },
    )?;
    ensure(
        block.height == 0,
        format!("GetBlock by genesis hash gave height {}", block.height),
    )?;
    let status = lib.status();
    ensure(
        status["network"] == "Regtest",
        format!("network {}", status["network"]),
    )?;
    ensure(
        status["rpcExposed"]["indexer"] == "" && status["rpcExposed"]["jsonRpc"] == "",
        format!("ports: {status}"),
    )?;
    println!(
        "in memory: GetLightdInfo chain={} blockHeight={} version={}; GetLatestBlock height={} hash={genesis} \
         (Regtest genesis); GetBlock by that hash OK; no TCP server",
        info.chain_name, info.block_height, info.version, tip.height
    );
    let (code, _, message) = lib.call("GetMempoolStream", &Empty {});
    ensure(
        code == UNIMPLEMENTED,
        format!("GetMempoolStream: grpc-status {code} ({message}), expected 12"),
    )?;
    println!("in memory: GetMempoolStream -> {code} UNIMPLEMENTED ({message})");

    let failures: usize = thread::scope(|s| {
        let callers: Vec<_> = (0..8)
            .map(|_| {
                s.spawn(|| {
                    (0..25)
                        .filter(|_| lib.call("GetLatestBlock", &ChainSpec {}).0 != 0)
                        .count()
                })
            })
            .collect();
        callers.into_iter().map(|c| c.join().unwrap()).sum()
    });
    ensure(
        failures == 0,
        format!("{failures} of 200 concurrent calls failed"),
    )?;
    println!("in memory: 8 threads x 25 concurrent GetLatestBlock, all OK");

    // JSON-RPC in memory: the reply's shape, the codes clients rely on, and what is refused.
    let count = lib.rpc_ok("getblockcount", "")?;
    ensure(count == 0, format!("getblockcount {count}"))?;
    let hash = lib.rpc_ok("getblockhash", "[0]")?;
    ensure(hash == REGTEST_GENESIS, format!("getblockhash 0: {hash}"))?;
    let named = lib.rpc_ok("getblockhash", r#"{"index":0}"#)?;
    ensure(named == REGTEST_GENESIS, format!("named params: {named}"))?;
    let chain = lib.rpc_ok("getblockchaininfo", "[]")?;
    ensure(chain["chain"] == CHAIN_NAME, format!("getblockchaininfo: {chain}"))?;
    let misc = lib.rpc_refused("getblockhash", r#"["x"]"#, -1)?;
    for method in ["stop", "rpc.discover", "nosuchmethod"] {
        lib.rpc_refused(method, "[]", -32601)?;
    }
    lib.rpc_refused("getblockcount", "1", -32600)?;
    lib.rpc_refused("getblockcount", "[", -32600)?;
    let no_miner = lib.rpc("generate", "[1]");
    ensure(
        !no_miner["error"].is_null() && no_miner["error"]["code"] != -32601,
        format!("generate without a miner address: {no_miner}"),
    )?;
    let failures: usize = thread::scope(|s| {
        let callers: Vec<_> = (0..8)
            .map(|_| {
                s.spawn(|| {
                    (0..25)
                        .filter(|_| lib.rpc("getblockcount", "")["error"] != serde_json::Value::Null)
                        .count()
                })
            })
            .collect();
        callers.into_iter().map(|c| c.join().unwrap()).sum()
    });
    ensure(failures == 0, format!("{failures} of 200 concurrent RPC calls failed"))?;
    println!(
        "in memory: JSON-RPC getblockcount, getblockhash by position and by name, getblockchaininfo; \
         bad params -> -1 ({misc}); stop, rpc.discover and an unknown method -> -32601; \
         params of another shape -> -32600; 200 concurrent calls OK"
    );

    let took = lib.stop()?;
    lib.rpc_refused("getblockcount", "", -9)?;
    let (code, _, message) = lib.call("GetLightdInfo", &Empty {});
    ensure(
        code == UNAVAILABLE,
        format!("after stop: grpc-status {code} ({message}), expected 14"),
    )?;
    println!(
        "stop: {} ms; then GetLightdInfo -> {code} UNAVAILABLE ({message})",
        took.as_millis()
    );

    // 2. Zebra's TCP servers, only with exposeRpc.
    let rpc = free_port();
    let refused = lib.start(&options_with_storage(dir, Some(rpc), false, None));
    ensure(
        refused
            .as_ref()
            .is_err_and(|e| e.contains("exposeRpc") && e.contains("rpc.listen_addr"))
            && lib.state() == STOPPED,
        format!("TCP servers without exposeRpc: {refused:?}"),
    )?;
    println!("without exposeRpc: {}", refused.unwrap_err());

    lib.start(&options_with_storage(dir, Some(rpc), true, None))?;
    wait_running(lib)?;
    // The same state again: its tip is known before any new block.
    wait_height(lib, 0)?;
    println!("restart: status height 0 before any new block");
    let exposed = &lib.status()["rpcExposed"];
    ensure(
        exposed["jsonRpc"] == format!("127.0.0.1:{rpc}").as_str(),
        format!("rpcExposed: {exposed}"),
    )?;
    let mined = json_rpc(rpc, "generate", serde_json::json!([2]))?;
    ensure(
        mined.as_array().is_some_and(|a| a.len() == 2),
        format!("generate gave {mined}"),
    )?;
    let (code, message, heights) = block_range(lib, 1, 2)?;
    ensure(
        code == 0 && heights == [1, 2],
        format!("GetBlockRange 1..=2: {code} {message} {heights:?}"),
    )?;
    let (code, message, partial) = block_range(lib, 1, 3)?;
    ensure(
        code == NOT_FOUND && partial == [1, 2],
        format!("GetBlockRange 1..=3: {code} {message} {partial:?}"),
    )?;
    println!(
        "exposeRpc: JSON-RPC generate mined 2 blocks; in memory, GetBlockRange 1..=2 -> frames {heights:?}; \
         1..=3 -> frames {partial:?}, then {code} NOT_FOUND ({message})"
    );


    let mined = lib.rpc_ok("generate", "[1]")?;
    ensure(
        mined.as_array().is_some_and(|a| a.len() == 1),
        format!("generate in memory gave {mined}"),
    )?;
    let count = lib.rpc_ok("getblockcount", "")?;
    ensure(count == 3, format!("getblockcount after mining: {count}"))?;
    let tcp_stop = json_rpc(rpc, "stop", serde_json::json!([]));
    ensure(
        tcp_stop.as_ref().is_err_and(|e| e.contains("-32601")) && lib.state() == RUNNING,
        format!("stop over TCP: {tcp_stop:?}"),
    )?;
    println!("exposeRpc: generate in memory mined block 3; stop over TCP -> -32601, node running");

    let took = lib.stop()?;
    for port in [rpc] {
        let addr = SocketAddr::from(([127, 0, 0, 1], port));
        ensure(
            TcpStream::connect_timeout(&addr, Duration::from_secs(2)).is_err(),
            format!("port {port} open after stop"),
        )?;
    }
    println!("stop: {} ms; rpc port closed", took.as_millis());

    let prune_preview = lib.prune_state(
        &serde_json::json!({
            "config": format!(
                "[network]\nnetwork = \"Regtest\"\n[state]\ncache_dir = {}\n",
                serde_json::to_string(&dir.join("state").display().to_string()).unwrap()
            ),
            "txRetention": 1001,
            "dryRun": true
        })
        .to_string(),
    );
    ensure(
        prune_preview["ok"] == true && prune_preview["dryRun"] == true,
        format!("prune_state preview failed: {prune_preview}"),
    )?;
    println!("prune_state preview OK: {prune_preview}");

    // 3. Mining and rewriting the chain stay on regtest, whatever the caller asks for.
    let testnet = dir.join("testnet");
    // No seed peers: a sandboxed build has no DNS, and the node would wait for them.
    let config = format!(
        "[network]\nnetwork = \"Testnet\"\nlisten_addr = \"127.0.0.1:0\"\ncache_dir = false\n\
         initial_testnet_peers = []\n\n\
         [state]\ncache_dir = {}\n",
        serde_json::to_string(&testnet.display().to_string()).unwrap()
    );
    lib.start(&serde_json::json!({ "config": config }).to_string())?;
    wait_running(lib)?;
    for method in ["generate", "invalidateblock", "addnode"] {
        lib.rpc_refused(method, "[]", -32601)?;
    }
    lib.rpc_ok("getblockchaininfo", "")?;
    let took = lib.stop()?;
    println!(
        "testnet: generate, invalidateblock and addnode -> -32601; getblockchaininfo answers; stop: {} ms",
        took.as_millis()
    );
    Ok(())
}

static STOP: AtomicBool = AtomicBool::new(false);

#[cfg(unix)]
fn stop_on_signal() {
    extern "C" fn on(_: c_int) {
        STOP.store(true, Ordering::SeqCst);
    }
    unsafe {
        libc::signal(libc::SIGTERM, on as libc::sighandler_t);
        libc::signal(libc::SIGINT, on as libc::sighandler_t);
    }
}

// Windows ends the process outright; RocksDB recovers from its write-ahead log.
#[cfg(windows)]
fn stop_on_signal() {}

/// As zebrad_module's static destructor does: calls in once more at exit, after macOS and
/// glibc have destroyed this thread's thread-locals.
#[cfg(unix)]
fn call_again_at_exit(lib: &Lib) {
    struct Calls {
        stop: unsafe extern "C" fn(),
        last_error: unsafe extern "C" fn() -> *const c_char,
        free: unsafe extern "C" fn(*const c_char),
    }
    static CALLS: std::sync::OnceLock<Calls> = std::sync::OnceLock::new();
    extern "C" fn at_exit() {
        if let Some(c) = CALLS.get() {
            unsafe {
                (c.stop)();
                (c.free)((c.last_error)());
            }
        }
    }
    let _ = CALLS.set(Calls { stop: lib.stop, last_error: lib.last_error, free: lib.free });
    unsafe { libc::atexit(at_exit) };
}

// The libc crate declares no atexit for Windows.
#[cfg(windows)]
fn call_again_at_exit(_: &Lib) {}

fn serve(lib: &Lib, config: &Path) -> Result<(), String> {
    let toml = std::fs::read_to_string(config).map_err(|e| format!("{}: {e}", config.display()))?;
    let options = serde_json::json!({
        "config": toml,
        "logFile": config.with_file_name("node.log").display().to_string(),
        "logFilter": "info",
        "exposeRpc": true,
    });
    stop_on_signal();
    lib.start(&options.to_string())?;
    wait_running(lib)?;
    println!("running: {}", lib.status());
    while !STOP.load(Ordering::SeqCst) {
        if lib.state() != RUNNING {
            return Err(format!("node left running: {}", lib.status()["lastError"]));
        }
        thread::sleep(Duration::from_millis(200));
    }
    lib.stop().map(|took| println!("stopped in {took:?}"))
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().collect();
    let Some(path) = args.get(1) else {
        eprintln!("usage: zakurad-c-smoke <path to libzakurad_c> [serve <zakurad.toml>]");
        return ExitCode::from(2);
    };
    let lib = match Lib::load(path) {
        Ok(lib) => lib,
        Err(e) => {
            eprintln!("FAIL: {e}");
            return ExitCode::FAILURE;
        }
    };
    println!("loaded: {}", lib.version());
    if let (Some("serve"), Some(config)) = (args.get(2).map(String::as_str), args.get(3)) {
        return match serve(&lib, Path::new(config)) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("FAIL: {e}");
                ExitCode::FAILURE
            }
        };
    }
    call_again_at_exit(&lib);
    let dir = std::env::temp_dir().join(format!("zakurad-c-smoke-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("temp dir");
    let result = run(&lib, &dir);
    unsafe { (lib.stop)() };
    if let Err(e) = &result {
        eprintln!("FAIL: {e}");
        if let Ok(log) = std::fs::read_to_string(dir.join("zebrad.log")) {
            let lines: Vec<&str> = log.lines().collect();
            eprintln!(
                "--- zebrad.log (last 40 lines)\n{}",
                lines[lines.len().saturating_sub(40)..].join("\n")
            );
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
    match result {
        Ok(()) => {
            println!("PASS");
            ExitCode::SUCCESS
        }
        Err(_) => ExitCode::FAILURE,
    }
}
