#!/usr/bin/env bash
# Build a cross-compilation sysroot from an SSH target with -dev packages
# installed. Architecture is detected from the target board via uname -m.
#
#   bash scripts/make-sysroot.sh user@board "$HOME/sysroots/rpi2"
#   bash scripts/make-sysroot.sh user@board "$HOME/sysroots/pi4"
#
# Avoid --relative so rsync does not nest /usr/usr/lib.
# On Debian 13 (usrmerge), /lib is a symlink to usr/lib; copy it as a symlink
# so the linker resolves the dynamic loader inside the sysroot.
set -euo pipefail

HOST="${1:?ssh host, e.g. user@board}"
DST="${2:-$HOME/sysroots/rpi2}"

arch=$(ssh -o BatchMode=yes "$HOST" uname -m)
case "$arch" in
  aarch64)
    multiarch=aarch64-linux-gnu
    loader=ld-linux-aarch64.so.1
    toolchain_alias=
    ;;
  armv7l|armv6l)
    multiarch=arm-linux-gnueabihf
    loader=ld-linux-armhf.so.3
    # Arm GNU Toolchain looks for startfiles in arm-none-linux-gnueabihf,
    # while Debian multiarch uses arm-linux-gnueabihf.
    toolchain_alias=arm-none-linux-gnueabihf
    ;;
  *)
    echo "unsupported architecture: $arch" >&2
    exit 1
    ;;
esac

mkdir -p "$DST/usr/lib" "$DST/usr/share"
rsync -a "$HOST:/usr/lib/$multiarch" "$DST/usr/lib/"
rsync -a "$HOST:/usr/lib/$loader" "$DST/usr/lib/"
rsync -a "$HOST:/usr/include" "$DST/usr/"
rsync -a "$HOST:/usr/share/pkgconfig" "$DST/usr/share/"
rsync -a "$HOST:/lib" "$DST/"
# Debian 13: linux-libc-dev headers symlink into /usr/lib/linux/uapi.
if ssh -o BatchMode=yes "$HOST" 'test -d /usr/lib/linux'; then
  rsync -a "$HOST:/usr/lib/linux" "$DST/usr/lib/"
fi
# libgcc.a and crtbegin.o live outside multiarch; clang on aarch64 needs them from the board.
if [ "$arch" = aarch64 ]; then
  rsync -a "$HOST:/usr/lib/gcc" "$DST/usr/lib/"
fi

if [ -n "$toolchain_alias" ]; then
  ln -sfn "$multiarch" "$DST/usr/lib/$toolchain_alias"
  for f in "$DST/usr/lib/$multiarch"/*.o; do
    [ -e "$f" ] || continue
    ln -sfn "$multiarch/$(basename "$f")" "$DST/usr/lib/$(basename "$f")"
  done
  for f in "$DST/usr/lib/$multiarch"/*.so; do
    [ -e "$f" ] || continue
    ln -sfn "$multiarch/$(basename "$f")" "$DST/usr/lib/$(basename "$f")"
  done
fi

echo "sysroot: $DST ($arch)"
