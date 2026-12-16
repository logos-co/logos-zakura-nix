// C ABI over Zakura's node: the Zcash node, in-process, as a shared library.
// Every returned `const char*` is owned by the caller; release it with ZAKURAD_free().
#ifndef LOGOS_ZAKURAD_C_H
#define LOGOS_ZAKURAD_C_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

enum ZAKURAD_State {
  ZAKURAD_STOPPED  = 0,
  ZAKURAD_STARTING = 1,
  ZAKURAD_RUNNING  = 2,  // set once ZAKURAD_grpc and ZAKURAD_rpc can answer
  ZAKURAD_STOPPING = 3,
  ZAKURAD_FAILED   = 4
};

// Starts the node on its own thread and returns at once. `options_json` is
// {"config": "<zakurad TOML>", "logFile": "...", "logFilter": "info", "exposeRpc": false}.
// A config that opens a TCP server (rpc.listen_addr, rpc.admin_listen_addr,
// rpc.indexer_listen_addr, health.listen_addr) is refused unless "exposeRpc" is true.
// Non-zero means refused; see ZAKURAD_last_error().
int ZAKURAD_start(const char* options_json);
// Signals the node, joins its thread, then releases it. Idempotent; any thread.
void ZAKURAD_stop(void);
int ZAKURAD_state(void);
// {"state", "network", "uptimeSecs", "cacheDir", "height", "finalizedHeight",
//  "estimatedHeight", "peers", "rpcExposed": {"jsonRpc", "adminRpc", "indexer", "health"},
//  "storageMode", "pruned", "pruneHeight", "txRetention", "lowestRetainedHeight",
//  "diskUsageBytes", "p2pStack", "lastStopMs", "version", "lastError"}.
const char* ZAKURAD_status_json(void);
// Why this thread's last ZAKURAD_start or ZAKURAD_grpc failed, until its next call into the
// library (other than this one and the free functions); else why the node last failed.
const char* ZAKURAD_last_error(void);
void ZAKURAD_free(const char* s);
const char* ZAKURAD_version(void);

// Calls the in-process lightwalletd CompactTxStreamer service in memory; no socket is involved.
// `path` is the gRPC path, e.g. "/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetBlockRange";
// `body` is uncompressed gRPC frames (flag 0, 4-byte big-endian length, message).
// Blocks until the response ends, then sets `*out` to its frames. Returns grpc-status.
int ZAKURAD_grpc(const char* path, const uint8_t* body, size_t body_len,
                 uint8_t** out, size_t* out_len);
// Releases ZAKURAD_grpc's `*out`, given its `*out_len`. Null is fine.
void ZAKURAD_free_bytes(uint8_t* p, size_t len);

// Calls the node's JSON-RPC in memory; no socket or cookie is involved. `params_json` is a JSON
// array or object, or null or "" for none.
const char* ZAKURAD_rpc(const char* method, const char* params_json);

// Runs offline finalized state pruning (or dry-run preview) while ZAKURAD_state() == ZAKURAD_STOPPED.
// `options_json` is {"config": "<zakurad TOML>", "txRetention": 10000, "dryRun": true}.
// Returns JSON summary {"ok":true,...} or {"ok":false,"error":"..."}. Release with ZAKURAD_free().
const char* ZAKURAD_prune_state(const char* options_json);

#ifdef __cplusplus
}
#endif

#endif  // LOGOS_ZAKURAD_C_H
