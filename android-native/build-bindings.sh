#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
MODE="${1:-debug}"
case "$MODE" in
  debug|release) ;;
  *) echo "usage: $0 [debug|release]" >&2; exit 2 ;;
esac
PROFILE=(build --locked --manifest-path "$ROOT/crates/xtrans-mobile/Cargo.toml")
if [[ "$MODE" == release ]]; then PROFILE+=(--release); fi
cargo "${PROFILE[@]}"
cargo run --locked --manifest-path "$ROOT/crates/xtrans-mobile/Cargo.toml" --bin uniffi-bindgen -- generate \
  --library "$ROOT/target/$MODE/libxtrans_mobile.so" \
  --config "$ROOT/crates/xtrans-mobile/uniffi.toml" --language kotlin --out-dir "$ROOT/android-native/core/src/main/java" \
  --no-format
# ktlint is not a dependency; the generated Kotlin is already in the shape the project keeps.
# The host build also feeds the JVM encoding test, which loads this file
# through JNA by absolute path; core/build.gradle.kts passes the path.
mkdir -p "$ROOT/android-native/core/build/host-lib"
cp "$ROOT/target/$MODE/libxtrans_mobile.so" "$ROOT/android-native/core/build/host-lib/"

if [[ "${XTRANS_BINDINGS_ONLY:-0}" == 1 ]]; then
  exit 0
fi
if ! command -v cargo-ndk >/dev/null || [[ -z "${ANDROID_NDK_HOME:-}" ]]; then
  echo "cargo-ndk and ANDROID_NDK_HOME are required for Android libraries." >&2
  echo "Set XTRANS_BINDINGS_ONLY=1 for host bindings and tests only." >&2
  exit 1
fi
if [[ ! -d "$ANDROID_NDK_HOME/toolchains/llvm/prebuilt" ]]; then
  echo "Android NDK not found at $ANDROID_NDK_HOME" >&2
  exit 1
fi

STRIP_TOOL="$(find "$ANDROID_NDK_HOME/toolchains/llvm/prebuilt" -maxdepth 3 -name llvm-strip -print -quit)"
if [[ -z "$STRIP_TOOL" ]]; then
  echo "llvm-strip was not found in $ANDROID_NDK_HOME" >&2
  exit 1
fi
declare -A JNI_ABI=([aarch64-linux-android]=arm64-v8a [armv7-linux-androideabi]=armeabi-v7a [x86_64-linux-android]=x86_64)
for target in "${!JNI_ABI[@]}"; do
  cargo ndk --target "$target" --platform 29 -o "$ROOT/android-native/core/src/main/jniLibs" "${PROFILE[@]}"
  ABI="${JNI_ABI[$target]}"
  "$STRIP_TOOL" --strip-debug "$ROOT/android-native/core/src/main/jniLibs/$ABI/libxtrans_mobile.so"
done
