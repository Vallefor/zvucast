#!/usr/bin/env bash
# Cargo wrapper for aarch64 cross-builds. Caller sets ZVUCAST_RELEASE if needed.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
sys="${PI4_SYSROOT:-$HOME/sysroots/pi4}"
if [ ! -d "$sys/usr/lib/aarch64-linux-gnu" ]; then
  echo "missing sysroot $sys — run: bash scripts/make-sysroot.sh user@board \"$sys\"" >&2
  exit 1
fi

unset PKG_CONFIG_PATH
export ZVUCAST_TARGET=aarch64
export PKG_CONFIG_ALLOW_CROSS=1
export PKG_CONFIG_SYSROOT_DIR="$sys"
export PKG_CONFIG_LIBDIR="$sys/usr/lib/aarch64-linux-gnu/pkgconfig:$sys/usr/share/pkgconfig"
export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER="$root/scripts/aarch64-clang.sh"
export CC_aarch64_unknown_linux_gnu="$root/scripts/aarch64-clang.sh"
export CFLAGS_aarch64_unknown_linux_gnu="--target=aarch64-linux-gnu --sysroot=$sys"
export BINDGEN_EXTRA_CLANG_ARGS_aarch64_unknown_linux_gnu="--target=aarch64-linux-gnu --sysroot=$sys"

exec cargo "$@"
