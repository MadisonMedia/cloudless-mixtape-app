#!/bin/sh
# Builds the television's package (.ipk): the web app and, beside it, the service.
#
# Needs cargo-zigbuild with Zig, the Rust target armv7-unknown-linux-gnueabi, and in WEBOS_SYSROOT
# the television's own libasound.so (/usr/lib/libasound.so.2) with an alsa.pc: cpal links ALSA on
# Linux even though the sound goes to PulseAudio.
set -e
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(dirname "$(dirname "$HERE")")
: "${WEBOS_SYSROOT:?the directory with the libasound.so of the television}"
TARGET=armv7-unknown-linux-gnueabi
OUT=${CARGO_TARGET_DIR:-$ROOT/target}

sh "$ROOT/app/build.sh"
cd "$ROOT"
PKG_CONFIG_ALLOW_CROSS=1 PKG_CONFIG_LIBDIR=$WEBOS_SYSROOT RUSTFLAGS="-L $WEBOS_SYSROOT -C strip=symbols" \
  cargo zigbuild -p mixtape-tv --release --target $TARGET.2.28
python3 "$HERE/package.py" "$OUT/$TARGET/release/mixtape-tv" "$OUT/mixtape-tv.ipk"
