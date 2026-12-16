# A regtest chain fixture run beside tests: zakurad-c-smoke serve + lightwalletd.
{ pkgs, smoke, libzakurad_c }:

let
  lib = "${libzakurad_c}/lib/libzakurad_c${pkgs.stdenv.hostPlatform.extensions.sharedLibrary}";

  zakurad = pkgs.writeShellScriptBin "zakurad" ''
    if [ "$#" -ne 3 ] || [ "$1" != -c ] || [ "$3" != start ]; then
      echo "usage: zakurad -c <zakurad.toml> start" >&2
      exit 2
    fi
    exec ${smoke}/bin/zakurad-c-smoke ${lib} serve "$2"
  '';

  lightwalletd = import ./lightwalletd.nix { inherit pkgs; };
in
{
  inherit zakurad lightwalletd;

  check = pkgs.runCommand "zakura-regtest-fixture-check" {
    __darwinAllowLocalNetworking = true;
    nativeBuildInputs = [ pkgs.curl pkgs.grpcurl ];
  } ''
    set -euo pipefail
    export HOME="$TMPDIR"
    cd "$TMPDIR"
    cat > zakurad.toml <<TOML
    [mining]
    miner_address = "tmLPctKo9j49rtCSKpwEBpLBeykiTGomGQs"
    [network]
    network = "Regtest"
    listen_addr = "127.0.0.1:38234"
    cache_dir = false
    p2p_stack = "legacy"
    [rpc]
    listen_addr = "127.0.0.1:38242"
    enable_cookie_auth = false
    [state]
    cache_dir = "$TMPDIR/state"
    TOML
    rpc() {
      curl -s --max-time 120 -H 'content-type: application/json' \
        --data-binary "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"$1\",\"params\":''${2:-[]}}" http://127.0.0.1:38242/
    }
    fail() { echo "FAIL: $1"; tail -n 30 zakurad.out node.log lwd.out lwd.log 2>/dev/null || true; exit 1; }

    ${zakurad}/bin/zakurad -c zakurad.toml start > zakurad.out 2>&1 &
    z=$!
    for _ in $(seq 1 240); do
      rpc getblockcount | grep -q '"result"' && break
      kill -0 "$z" 2>/dev/null || fail "zakurad exited"
      sleep 0.5
    done
    # A refusal also carries "result" (null), so look for the mined hashes.
    mined=$(rpc generate '[3]')
    echo "$mined" | grep -q '"result":\[' || fail "generate: $mined"

    ${lightwalletd}/bin/lightwalletd --no-tls-very-insecure --grpc-bind-addr 127.0.0.1:39077 \
      --http-bind-addr 127.0.0.1:39078 --rpchost 127.0.0.1 --rpcport 38242 --rpcuser x --rpcpassword x \
      --data-dir lwd --log-file lwd.log > lwd.out 2>&1 &
    l=$!
    tip=""
    for _ in $(seq 1 240); do
      tip=$(grpcurl -plaintext -max-time 5 127.0.0.1:39077 cash.z.wallet.sdk.rpc.CompactTxStreamer/GetLatestBlock 2>/dev/null || true)
      echo "$tip" | grep -q '"height": "3"' && break
      kill -0 "$l" 2>/dev/null || fail "lightwalletd exited"
      sleep 0.5
    done
    echo "$tip" | grep -q '"height": "3"' || fail "lightwalletd never served block 3: $tip"
    kill "$l"
    wait "$l" || true

    kill "$z"
    wait "$z" || fail "zakurad exited $? on SIGTERM"
    grep -q "stopped in" zakurad.out || fail "no clean stop"
    { echo "lightwalletd tip: $tip"; grep "stopped in" zakurad.out; } | tee "$out"
  '';
}
