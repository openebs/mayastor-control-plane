#!/usr/bin/env bash

# Builds the vm used by the rwx test, as ./result.
# It can take a while when it's not in the nix store yet, so it may be started ahead of the test.
# When it's needed before it's complete, a 2nd build simply waits for the 1st: nix locks what it
# builds. For this it must be the very same build, so always build it with this script.

set -euo pipefail

cd "$(realpath "$(dirname "$0")")"
# Shared with the vm, from where it runs our binaries.
WORKSPACE_ROOT="$(realpath ../../..)"
export WORKSPACE_ROOT

CONFIG="nixos-config=$PWD/csi-node-2.nix"
if grep -qs "^ID=nixos" /etc/os-release; then
  # todo: any advantage is using nixos-rebuild?
  nixos-rebuild build-vm -I "$CONFIG"
else
  nix build -f "<nixpkgs/nixos>" -I "$CONFIG" config.system.build.vm \
    --extra-experimental-features nix-command --out-link "$PWD/result"
fi
