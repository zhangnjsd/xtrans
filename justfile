# Project tasks. Run `just` to list them.

default:
    @just --list

# Root of the checkout, resolved for recipes that change directory.
root := justfile_directory()

# Android NDK; the release bindings need it.
ndk_home := env("ANDROID_NDK_HOME", "/opt/android-sdk/ndk/27.2.12479018")
# Android SDK root.
sdk_home := env("ANDROID_HOME", "/opt/android-sdk")
# Gradle launcher; the project has no wrapper.
gradle_cache := env("HOME", "") / ".gradle" / "wrapper" / "dists" / "gradle-9.5.0-all" / "aca6g93cdtcf0oapcfka748qh" / "gradle-9.5.0" / "bin" / "gradle"
gradle := env("GRADLE", "")
# Build mode for the Android package: debug or release.
mode := "release"
# Gradle task name for the mode.
task := if mode == "debug" { "Debug" } else { "Release" }
# Release keystore; unset leaves the release package unsigned.
keystore := env("XTRANS_KEYSTORE", "")
# Gradle output name: signed packages drop the `-unsigned` suffix.
gradle_apk := if keystore == "" { "app-" + mode + "-unsigned.apk" } else { "app-" + mode + ".apk" }
# Output name of the Android package in target/dist.
apk := "xtrans" + (if keystore == "" { "-unsigned" } else { "" }) + "-" + mode + ".apk"

# Where release artifacts are collected.
dist := root / "target" / "dist"

# Format every crate.
fmt:
    cargo fmt --all

# Format, then reject every clippy warning.
lint: fmt
    cargo clippy --workspace --all-targets --locked -- -D warnings

# Run the unit and integration tests.
test:
    cargo test --workspace --locked

# Lint and test.
check: lint test

# Build the desktop daemon and the relay.
build:
    cargo build --workspace --locked

# Build the desktop daemon and both relay binaries in release mode.
release:
    cargo build --release --locked -p xtransd -p xtrans-relay --bins

# Directory the `relay` recipe stores its database in.
relay_dir := root / "target" / "relay"

# Start a local relay on port 8080. Pass `just relay false` to drop the token check.
relay auth="true":
    cargo run --locked -p xtrans-relay --bin xtrans-relay -- --listen 127.0.0.1:8080 --data-dir {{quote(relay_dir)}} --auth-required={{quote(auth)}}

# Print a bearer token for one device and register it with the local relay.
relay-token device="desktop":
    cargo run --locked -p xtrans-relay --bin xtrans-relay-token -- --database {{quote(relay_dir / "relay.db")}} --device {{quote(device)}}

# Build the debug daemon and relay that both smoke scripts start.
smoke-bin:
    cargo build --locked -p xtransd -p xtrans-relay --bins

# Run the two-daemon smoke: pairing, clipboard, files, relay fallback, locks.
smoke: smoke-bin
    python3 scripts/smoke_daemon.py

# Run the interrupted-transfer smoke: a sender restart mid-transfer.
smoke-migration: smoke-bin
    python3 scripts/smoke_migration.py

# Rebuild the UniFFI bindings and the native Android libraries for every ABI.
android-bindings:
    ANDROID_NDK_HOME={{quote(ndk_home)}} bash android-native/build-bindings.sh {{quote(mode)}}

# Build the Android package; runs `android-bindings` first.
android-apk: android-bindings
    @if [ -n {{quote(gradle)}} ]; then launcher={{quote(gradle)}}; \
    elif command -v gradle >/dev/null 2>&1; then launcher=gradle; \
    else launcher={{quote(gradle_cache)}}; fi; \
    ANDROID_HOME={{quote(sdk_home)}} "$launcher" -p android-native assemble{{task}} -q

# Create a release keystore once; prints the generated password when none is set.
android-key:
    bash scripts/create-release-key.sh

# Copy the package Gradle produced into target/dist; signed when XTRANS_KEYSTORE is set.
android-collect:
    @src={{quote("android-native/app/build/outputs/apk/" + mode + "/" + gradle_apk)}}; \
    mkdir -p {{quote(dist)}} && cp "$src" {{quote(dist / apk)}} && echo {{quote(dist / apk)}}

# Build the Android package, signed when XTRANS_KEYSTORE is set.
android: android-apk android-collect

# Install the latest package on a connected phone. Set ADB_SERIAL when multiple devices are connected.
android-install:
    @if [ -n "${ADB_SERIAL:-}" ]; then \
        adb -s "$ADB_SERIAL" install -r {{quote(dist / apk)}}; \
    else \
        adb install -r {{quote(dist / apk)}}; \
    fi

# Collect the desktop daemon and the relay under target/dist.
dist: release
    mkdir -p {{quote(dist)}}
    cp target/release/xtransd {{quote(dist / "xtransd")}}
    cp target/release/xtrans-relay {{quote(dist / "xtrans-relay")}}
    cp target/release/xtrans-relay-token {{quote(dist / "xtrans-relay-token")}}
    cp LICENSE {{quote(dist / "LICENSE")}}

# Collect the desktop binaries and the signed Android package.
dist-all: dist android

# Remove build output.
clean:
    cargo clean
    rm -rf {{quote(dist)}}
