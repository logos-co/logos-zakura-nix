# The smoke test: a binary that dlopens libzakurad_c and checks lifecycle, in-memory gRPC/RPC, and pruning.
{ pkgs, rustPlatform, zakuraSrc, crateSrc, libzakurad_c }:

let
  inherit (pkgs) stdenv;

  smoke = rustPlatform.buildRustPackage {
    pname = "zakurad-c-smoke";
    version = "0.1.0";
    src = crateSrc;
    cargoLock.lockFile = ../zakurad-c/Cargo.lock;
    postUnpack = ''
      ln -s ${zakuraSrc} zakura
    '';
    nativeBuildInputs = [ pkgs.protobuf ];
    cargoBuildFlags = [ "-p" "zakurad-c-smoke" ];
    doCheck = false;
    meta.mainProgram = "zakurad-c-smoke";
  };
in
{
  inherit smoke;

  check = pkgs.runCommand "zakurad-c-smoke-check" {
    __darwinAllowLocalNetworking = true;
  } ''
    set -o pipefail
    export HOME="$TMPDIR"
    ${smoke}/bin/zakurad-c-smoke ${libzakurad_c}/lib/libzakurad_c${stdenv.hostPlatform.extensions.sharedLibrary} | tee "$out"
  '';
}
