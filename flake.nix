{
  description = "Logos zakura-nix: Zakura, the Zcash node, patched to run in-process and built as libzakurad_c.";

  inputs = {
    logos-nix.url = "github:logos-co/logos-nix";
    nixpkgs.follows = "logos-nix/nixpkgs";
    rust-overlay.url = "github:oxalica/rust-overlay";
    rust-overlay.inputs.nixpkgs.follows = "nixpkgs";
  };

  outputs = { self, nixpkgs, rust-overlay, logos-nix, ... }:
    let
      lib = nixpkgs.lib;
      systems = [ "aarch64-darwin" "x86_64-darwin" "aarch64-linux" "x86_64-linux" ];

      crateFiles = [
        ./zakurad-c/Cargo.toml
        ./zakurad-c/Cargo.lock
        ./zakurad-c/build.rs
        ./zakurad-c/proto
        ./zakurad-c/src
        ./zakurad-c/include
        ./zakurad-c/zakurad_c.exp
        ./zakurad-c/zakurad_c.map
        ./zakurad-c/smoke/Cargo.toml
      ];
      source = files: lib.fileset.toSource { root = ./zakurad-c; fileset = lib.fileset.unions files; };

      perSystem = system:
        let
          pkgs = import nixpkgs { inherit system; overlays = [ (import rust-overlay) ]; };
          toolchain = pkgs.rust-bin.stable."1.97.0".minimal;
          rustPlatform = pkgs.makeRustPlatform { cargo = toolchain; rustc = toolchain; };
          zakura = import ./nix/zakura-src.nix { inherit pkgs; };

          libzakurad_c = import ./nix/zakurad-c.nix {
            inherit pkgs rustPlatform;
            zakuraSrc = zakura.patched;
            crateSrc = source crateFiles;
          };
          smoke = import ./nix/smoke.nix {
            inherit pkgs rustPlatform libzakurad_c;
            zakuraSrc = zakura.patched;
            crateSrc = source (crateFiles ++ [ ./zakurad-c/smoke/src ./zakurad-c/smoke/build.rs ]);
          };
          regtest = import ./nix/regtest-fixture.nix { inherit pkgs libzakurad_c; smoke = smoke.smoke; };
        in
        {
          packages = {
            default = libzakurad_c;
            inherit libzakurad_c;
            zakura-src = zakura.patched;
            zakurad-c-smoke = smoke.smoke;
            regtest-zakurad = regtest.zakurad;
            inherit (regtest) lightwalletd;
          };
          checks = {
            patches = pkgs.runCommand "zakura-patch-guard" { nativeBuildInputs = [ pkgs.python3 ]; } ''
              set -o pipefail
              bash ${./ci/check-patches.sh} ${zakura.upstream} ${./patches/zakura} ${./zakurad-c/Cargo.lock} | tee "$out"
            '';
            smoke = smoke.check;
            regtest-fixture = regtest.check;
          };
        };

      all = lib.genAttrs systems perSystem;

      windowsPkgs = import nixpkgs { system = "x86_64-linux"; overlays = [ (import rust-overlay) ]; };
      windows =
        let
          pkgs = windowsPkgs;
          zakura = import ./nix/zakura-src.nix { inherit pkgs; };
        in
        import ./nix/windows.nix {
          inherit pkgs;
          wpkgs = logos-nix.lib.mkWindowsPkgs { buildSystem = "x86_64-linux"; };
          toolchain = pkgs.rust-bin.stable."1.97.0".minimal.override { targets = [ "x86_64-pc-windows-gnu" ]; };
          zakuraSrc = zakura.patched;
          crateSrc = source (crateFiles ++ [ ./zakurad-c/zakurad_c.def ]);
          smokeSrc = source (crateFiles ++ [ ./zakurad-c/zakurad_c.def ./zakurad-c/smoke/src ./zakurad-c/smoke/build.rs ]);
        };
    in
    {
      packages = lib.mapAttrs (_: s: s.packages) all // {
        x86_64-windows = {
          default = windows.libzakurad_c;
          inherit (windows) libzakurad_c;
          zakurad-c-smoke = windows.smoke;
        };
      };
      checks = lib.mapAttrs (_: s: s.checks) all;
    };
}
