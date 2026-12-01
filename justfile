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
gradle := env("GRADLE", env("HOME", "") / ".gradle" / "wrapper" / "dists" / "gradle-9.5.0-all" / "aca6g93cdtcf0oapcfka748qh" / "gradle-9.5.0" / "bin" / "gradle")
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
    cargo clippy --workspace --all-targets -- -D warnings

# Run the unit and integration tests.
test:
    cargo test --workspace

# Lint and test.
check: lint test

# Build the desktop daemon and the relay.
build:
    cargo build --workspace

# Build the desktop daemon and both relay binaries in release mode.
release:
    cargo build --release -p xtransd -p xtrans-relay --bins

# Directory the `relay` recipe stores its database in.
relay_dir := root / "target" / "relay"

# Start a local relay on port 8080. Pass `just relay false` to drop the token check.
relay auth="true":
    cargo run -p xtrans-relay --bin xtrans-relay -- --listen 127.0.0.1:8080 --data-dir {{relay_dir}} --auth-required={{auth}}

# Print a bearer token for one device and register it with the local relay.
relay-token device="desktop":
    cargo run -p xtrans-relay --bin xtrans-relay-token -- --database {{relay_dir}}/relay.db --device {{device}}

# Build the debug daemon that both smoke scripts start.
smoke-bin:
    cargo build -p xtransd

# Run the two-daemon smoke: pairing, clipboard, files, relay fallback, locks.
smoke: smoke-bin
    python3 scripts/smoke_daemon.py

# Run the interrupted-transfer smoke: a sender restart mid-transfer.
smoke-migration: smoke-bin
    python3 scripts/smoke_migration.py

# Rebuild the UniFFI bindings and the native Android libraries for every ABI.
android-bindings:
    ANDROID_NDK_HOME={{ndk_home}} bash android-native/build-bindings.sh {{mode}}

# Build the Android package; runs `android-bindings` first.
android-apk: android-bindings
    ANDROID_HOME={{sdk_home}} {{gradle}} -p android-native assemble{{task}} -q

# Create a release keystore once; prints the generated password when none is set.
android-key:
    bash scripts/create-release-key.sh

# Copy the package Gradle produced into target/dist; signed when XTRANS_KEYSTORE is set.
android-collect:
    @src=android-native/app/build/outputs/apk/{{mode}}/{{gradle_apk}}; \
    mkdir -p {{dist}} && cp $src {{dist}}/{{apk}} && echo {{dist}}/{{apk}}

# Build the Android package, signed when XTRANS_KEYSTORE is set.
android: android-apk android-collect

# Install the latest package on a connected phone.
android-install:
    adb install -r {{dist}}/{{apk}}

# Collect the desktop daemon and the relay under target/dist.
dist: release
    mkdir -p {{dist}}
    cp target/release/xtransd {{dist}}/
    cp target/release/xtrans-relay {{dist}}/
    cp target/release/xtrans-relay-token {{dist}}/

# Collect the desktop binaries and the signed Android package.
dist-all: dist android

# Remove build output.
clean:
    cargo clean
    rm -rf {{dist}}
