# Zakura at its release tag, fetched by hash, and the same tree with patches/zakura applied.
# ci/check-patches.sh (checks.<system>.patches) holds the series to its allowlist.
{ pkgs }:

let
  version = "1.10.0";

  upstream = pkgs.fetchFromGitHub {
    owner = "zakura-core";
    repo = "zakura";
    rev = "v${version}";
    hash = "sha256-HYPBTLEbnhdLkkmuJUo0T7MiWw3nTPGkSBqDF02FPCw=";
  };

  patchDir = ../patches/zakura;
in
{
  inherit version upstream;

  patched = pkgs.applyPatches {
    name = "zakura-src-${version}-patched";
    src = upstream;
    patches = map (name: patchDir + "/${name}") (builtins.attrNames (builtins.readDir patchDir));
  };
}
