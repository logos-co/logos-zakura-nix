# libzakurad_c: Zakura's node, run in-process, as a shared library with a C ABI.
{ pkgs, rustPlatform, zakuraSrc, crateSrc }:

let
  inherit (pkgs) lib stdenv;
  isDarwin = stdenv.hostPlatform.isDarwin;
  ext = stdenv.hostPlatform.extensions.sharedLibrary;
  exports = "${crateSrc}/zakurad_c.${if isDarwin then "exp" else "map"}";

  exportsLinker = pkgs.writeShellScript "zakurad-c-link" ''
    args=() swapped=0 path_next=0
    for a in "$@"; do
      if [ "$path_next" = 1 ]; then args+=("-Wl,${exports}"); path_next=0; swapped=1; continue; fi
      case "$a" in
        -Wl,-exported_symbols_list) args+=("$a"); path_next=1 ;;
        -Wl,--version-script=*) args+=("-Wl,--version-script=${exports}"); swapped=1 ;;
        *) args+=("$a") ;;
      esac
    done
    [ "$swapped" = 1 ] || { echo "zakurad-c-link: rustc passed no export list to swap" >&2; exit 1; }
    exec ${stdenv.cc}/bin/cc "''${args[@]}"
  '';
in
rustPlatform.buildRustPackage {
  pname = "zakurad_c";
  version = (lib.importTOML ../zakurad-c/Cargo.toml).package.version;

  src = crateSrc;
  cargoLock.lockFile = ../zakurad-c/Cargo.lock;

  postUnpack = ''
    ln -s ${zakuraSrc} zakura
  '';

  nativeBuildInputs = [ pkgs.protobuf rustPlatform.bindgenHook ];

  buildPhase = ''
    runHook preBuild
    CARGO_PROFILE_RELEASE_STRIP=false cargo rustc -p zakurad_c --lib --profile release --offline \
      -j "$NIX_BUILD_CORES" --target ${stdenv.hostPlatform.rust.rustcTargetSpec} \
      -- -C linker=${exportsLinker} ${if isDarwin
        then "-C link-arg=-Wl,-install_name,$out/lib/libzakurad_c${ext}"
        else "-C link-arg=-Wl,-soname,libzakurad_c${ext}"}
    runHook postBuild
  '';

  installPhase = ''
    runHook preInstall
    install -Dm0755 target/${stdenv.hostPlatform.rust.rustcTargetSpec}/release/libzakurad_c${ext} $out/lib/libzakurad_c${ext}
    install -Dm0644 include/zakurad_c.h $out/include/zakurad_c.h
    install -Dm0644 ${zakuraSrc}/LICENSE-MIT $out/lib/LICENSE-MIT.zakura
    install -Dm0644 ${zakuraSrc}/LICENSE-APACHE $out/lib/LICENSE-APACHE.zakura
    runHook postInstall
  '';

  doCheck = false;
  doInstallCheck = true;
  installCheckPhase = ''
    runHook preInstallCheck
    bash ${../ci/check-exports.sh} $out/lib/libzakurad_c${ext} $out/include/zakurad_c.h
    runHook postInstallCheck
  '';

  dontStrip = isDarwin;

  meta = {
    description = "Zakura, the Zcash node, run in-process behind a C ABI with embedded CompactTxStreamer";
    license = with lib.licenses; [ mit asl20 ];
  };
}
