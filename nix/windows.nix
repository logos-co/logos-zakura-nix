# libzakurad_c and its smoke test for Windows: cross builds from x86_64-linux with the family's
# MinGW toolchain (logos-nix: GCC with the mcf thread model, against the UCRT).
{ pkgs, wpkgs, toolchain, zakuraSrc, crateSrc, smokeSrc }:

let
  inherit (pkgs) lib;
  target = "x86_64-pc-windows-gnu";
  u = "x86_64_pc_windows_gnu";
  cc = wpkgs.stdenv.cc;
  triple = wpkgs.stdenv.hostPlatform.config;
  tool = name: "${cc.bintools.bintools}/bin/${cc.targetPrefix}${name}";
  inherit (wpkgs.windows) pthreads mcfgthreads mingw_w64_headers;
  libclang = pkgs.llvmPackages.libclang;
  rustPlatform = pkgs.makeRustPlatform { cargo = toolchain; rustc = toolchain; };

  # GCC's runtime, which zakurad_c.dll imports; Logos hosts ship these same files.
  runtimeDlls = [
    "${cc.cc.lib}/${triple}/lib/libstdc++-6.dll"
    "${cc.cc.lib}/${triple}/lib/libgcc_s_seh-1.dll"
    "${mcfgthreads}/bin/libmcfgthread-2.dll"
  ];

  # rustc's final link, with our export list for the one rustc writes, and libgcc shared as
  # g++ links it: static libgcc_eh gives the DLL its own emulated TLS, and RocksDB's
  # std::call_once then crashes (rust-rocksdb#665). -lmcfgthread goes last: rustc links
  # with -nodefaultlibs, and C++ under the mcf thread model needs it.
  linker = pkgs.writeShellScript "zakurad-c-link-windows" ''
    args=() swapped=0
    for a in "$@"; do
      case "$a" in
        -Wl,*.def) args+=("-Wl,${crateSrc}/zakurad_c.def"); swapped=1 ;;
        *.def) args+=("${crateSrc}/zakurad_c.def"); swapped=1 ;;
        -lgcc_eh) args+=("-lgcc_s") ;;
        *) args+=("$a") ;;
      esac
    done
    [ "$swapped" = 1 ] || { echo "zakurad-c-link-windows: rustc passed no export list to swap" >&2; exit 1; }
    exec ${cc}/bin/${cc.targetPrefix}cc "''${args[@]}" -lmcfgthread
  '';

  # logos-module-builder's Rust cross environment, plus mcfgthread's headers for C++.
  common = {
    version = (lib.importTOML ../zakurad-c/Cargo.toml).package.version;
    cargoDeps = rustPlatform.importCargoLock { lockFile = ../zakurad-c/Cargo.lock; };
    # zakurad-c/Cargo.toml takes Zakura's crates from ../zakura.
    postUnpack = ''
      ln -s ${zakuraSrc} zakura
    '';
    # MinGW's binutils: rustc runs x86_64-w64-mingw32-dlltool for raw-dylib imports (windows-sys).
    nativeBuildInputs = [ pkgs.protobuf rustPlatform.cargoSetupHook toolchain cc.bintools.bintools ];
    env = {
      "CARGO_TARGET_${lib.toUpper u}_LINKER" = "${cc}/bin/${cc.targetPrefix}cc";
      # std links -l:libpthread.a, which mingw-w64 built against mcfgthread does not have;
      # the second path is for the linker's -lmcfgthread.
      "CARGO_TARGET_${lib.toUpper u}_RUSTFLAGS" = "-L native=${pthreads}/lib -L native=${mcfgthreads}/lib";
      "CC_${u}" = "${cc}/bin/${cc.targetPrefix}cc";
      "CXX_${u}" = "${cc}/bin/${cc.targetPrefix}c++";
      "AR_${u}" = tool "ar";
      "CFLAGS_${u}" = "-I${pthreads}/include";
      # <mutex> and <thread> include mcfgthread/gthr.h (RocksDB, zcash_script).
      "CXXFLAGS_${u}" = "-I${pthreads}/include -isystem ${mcfgthreads.dev}/include";
      LIBCLANG_PATH = "${libclang.lib}/lib";
    };
    # bindgen (librocksdb-sys) parses with the build platform's libclang, for the target.
    preBuild = ''
      export BINDGEN_EXTRA_CLANG_ARGS_${u}="--target=${triple} -isystem $(echo ${libclang.lib}/lib/clang/*/include) -isystem ${mingw_w64_headers}/include"
    '';
    # The build platform's strip cannot read PE files; installPhase strips with MinGW's.
    dontStrip = true;
  };

  libzakurad_c = pkgs.stdenv.mkDerivation (common // {
    pname = "zakurad_c";
    src = crateSrc;

    buildPhase = ''
      runHook preBuild
      CARGO_PROFILE_RELEASE_STRIP=false cargo rustc -p zakurad_c --lib --profile release --offline \
        -j "$NIX_BUILD_CORES" --target ${target} -- -C linker=${linker}
      runHook postBuild
    '';

    # The DLL and its import library side by side, as logos-module-builder links and ships them.
    installPhase = ''
      runHook preInstall
      built=target/${target}/release
      install -Dm0755 $built/zakurad_c.dll $out/lib/zakurad_c.dll
      ${tool "strip"} --strip-all $out/lib/zakurad_c.dll
      install -Dm0644 $built/libzakurad_c.dll.a $out/lib/libzakurad_c.dll.a
      install -Dm0644 include/zakurad_c.h $out/include/zakurad_c.h
      install -Dm0644 ${zakuraSrc}/LICENSE-MIT $out/lib/LICENSE-MIT.zakura
      install -Dm0644 ${zakuraSrc}/LICENSE-APACHE $out/lib/LICENSE-APACHE.zakura
      runHook postInstall
    '';

    doInstallCheck = true;
    installCheckPhase = ''
      runHook preInstallCheck
      pe=$(${tool "objdump"} -p $out/lib/zakurad_c.dll)
      # Exactly the functions the header declares, as ci/check-exports.sh asserts on Unix.
      want=$(grep -o -E 'ZAKURAD_[a-z_]+\(' include/zakurad_c.h | tr -d '(' | sort -u)
      got=$(echo "$pe" | awk '/^\[Ordinal\/Name Pointer\] Table/ { t = 1; next } t && /^\t\[/ { print $NF } t && /^$/ { t = 0 }' | sort -u)
      [ "$got" = "$want" ] || { echo "exports of zakurad_c.dll differ from zakurad_c.h:" >&2; diff <(echo "$want") <(echo "$got") >&2; exit 1; }
      echo "exports: $(echo "$got" | wc -l) ZAKURAD_* functions and nothing else"
      # The libgcc_s link above: emulated TLS must come from libgcc_s_seh-1.dll, as libstdc++'s does.
      echo "$pe" | awk '/DLL Name:/ { d = ($3 == "libgcc_s_seh-1.dll") } d && /__emutls_get_address/ { f = 1 } END { exit !f }' \
        || { echo "zakurad_c.dll does not take __emutls_get_address from libgcc_s_seh-1.dll" >&2; exit 1; }
      if echo "$pe" | grep -qi 'DLL Name: msvcrt.dll'; then
        echo "zakurad_c.dll imports msvcrt.dll beside the UCRT" >&2; exit 1
      fi
      echo "imports: $(echo "$pe" | awk '/DLL Name:/ { print $3 }' | sort -fu | tr '\n' ' ')"
      runHook postInstallCheck
    '';

    meta = {
      description = "Zakura, the Zcash node, run in-process behind a C ABI (Windows)";
      license = with lib.licenses; [ mit asl20 ];
    };
  });

  # A runnable tree: the smoke binary beside zakurad_c.dll and GCC's runtime.
  smoke = pkgs.stdenv.mkDerivation (common // {
    pname = "zakurad-c-smoke";
    src = smokeSrc;

    buildPhase = ''
      runHook preBuild
      cargo build -p zakurad-c-smoke --release --offline -j "$NIX_BUILD_CORES" --target ${target}
      runHook postBuild
    '';

    installPhase = ''
      runHook preInstall
      install -Dm0755 target/${target}/release/zakurad-c-smoke.exe $out/bin/zakurad-c-smoke.exe
      ${tool "strip"} --strip-all $out/bin/zakurad-c-smoke.exe
      install -m0755 ${libzakurad_c}/lib/zakurad_c.dll ${lib.escapeShellArgs runtimeDlls} $out/bin/
      runHook postInstall
    '';

    meta.mainProgram = "zakurad-c-smoke.exe";
  });
in
{
  inherit libzakurad_c smoke;
}
