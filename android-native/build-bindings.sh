#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
MODE="${1:-debug}"
PROFILE=(build --manifest-path "$ROOT/crates/xtrans-mobile/Cargo.toml")
if [[ "$MODE" == release ]]; then PROFILE+=(--release); fi
cargo "${PROFILE[@]}"
cargo run --manifest-path "$ROOT/crates/xtrans-mobile/Cargo.toml" --bin uniffi-bindgen -- generate \
  --library "$ROOT/crates/xtrans-mobile/target/$MODE/libxtrans_mobile.so" \
  --config "$ROOT/crates/xtrans-mobile/uniffi.toml" --language kotlin --out-dir "$ROOT/android-native/core/src/main/java"
if command -v cargo-ndk >/dev/null && [[ -n "${ANDROID_NDK_HOME:-}" ]]; then
  for target in aarch64-linux-android armv7-linux-androideabi x86_64-linux-android; do
    cargo ndk --target "$target" --platform 29 -o "$ROOT/android-native/core/src/main/jniLibs" "${PROFILE[@]}" ${MODE/release/--release}
  done
else
  echo "cargo-ndk/ANDROID_NDK_HOME not installed; Kotlin bindings built, native Android libraries skipped" >&2
fi
