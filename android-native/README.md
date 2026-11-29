# Android native

## Build

Install JDK 17, Android SDK 35, Android NDK 27+ and `cargo-ndk`. Add the Android Rust targets with `rustup target add aarch64-linux-android armv7-linux-androideabi x86_64-linux-android`. Set `ANDROID_HOME` and `ANDROID_NDK_HOME`.

```sh
./android-native/build-bindings.sh debug
cd android-native
gradle :app:assembleDebug
adb install app/build/outputs/apk/debug/app-debug.apk
```

`build-bindings.sh` creates Kotlin bindings under `core/src/main/java/uniffi/xtrans/` and, when an NDK is installed, copies `libxtrans_mobile.so` into the ABI directories. It is safe to run the script without an NDK for host tests and binding generation. The generated bindings are build products, not source to edit. Do not add this crate back to the root Cargo workspace; it has explicit versions so it can build independently.

The current checkout does not include Gradle wrapper JARs. Run `gradle wrapper --gradle-version 9.0` once with a locally installed Gradle, then use `./gradlew` thereafter. Android builds require the generated UniFFI sources and at least one packaged native ABI; they cannot be completed in a host-only environment without an NDK.

## Integration

- `XtransApplication` owns one `XtransRuntime`; `XtransService` owns foreground lifecycle. Grant nearby-device, Wi-Fi and notification permissions before starting the service, and opt out of battery restrictions if persistent background operation is needed.
- Clipboard access is foreground/user-initiated on modern Android. `AndroidPlatformClipboard` polls only while a lifecycle observer permits it; incoming clips are written by the Rust callback.
- `ACTION_SEND` accepts any single document MIME type. The picker uses `ACTION_OPEN_DOCUMENT`; persistable URI permissions and `ContentResolver` streams mean no broad storage permission or image-only conversion is used.
- Choose a receive folder with `ACTION_OPEN_DOCUMENT_TREE`. Without a chosen folder, received files are kept in app-private `files/incoming`.
- GATT reassembles BLE fragments and passes complete frames into Rust. NSD supplies discovered peers. File offers must be accepted in the UI before streaming begins.
- Protocol checks run on the host with `cargo test --manifest-path crates/xtrans-mobile/Cargo.toml`.

The GATT transport is the mobile bootstrap/control path. Production LAN QUIC/P2P socket integration must supply the peer connection and the 64 KiB credit path from the core transport; advertising NSD alone does not create a connection.
