# Android native client

The Android client is a Kotlin/Compose application around the `xtrans-mobile` UniFFI crate. LAN, BLE, routing, and protocol logic live in Rust; Kotlin provides Android services and platform callbacks.

## Build

Requirements:

- JDK 17 or newer
- Android SDK 35
- Android NDK 27+
- `cargo-ndk`
- Android Rust targets:

```sh
rustup target add aarch64-linux-android armv7-linux-androideabi x86_64-linux-android
```

Set `ANDROID_HOME` and `ANDROID_NDK_HOME`. The repository has no Gradle wrapper, so set `GRADLE` to a local Gradle executable or use the installed Gradle directly.

Build from the repository root:

```sh
just android-bindings
just android-apk
just android-install
```

`just android` builds the package and copies it to `target/dist`. If `XTRANS_KEYSTORE` is set, the release package is signed; otherwise it remains unsigned. Run `just android-key` once to create a keystore.

`build-bindings.sh` validates its mode, regenerates the Kotlin bindings, builds the host library for JVM tests, and builds the three Android ABIs. APK builds fail when the NDK is missing instead of silently reusing stale native libraries. To regenerate only host bindings, run:

```sh
XTRANS_BINDINGS_ONLY=1 bash android-native/build-bindings.sh release
```

## Integration

- `XtransApplication` owns one `XtransRuntime`; `XtransService` owns foreground lifecycle. The first launch requests nearby-device, Wi-Fi, and notification permissions. If Shizuku is running, the app also requests its background-clipboard permission. Exempt the app from battery restrictions when persistent background operation is needed.
- Android 10+ restricts clipboard reads to focused apps and the default input method. The app polls while allowed and provides `PROCESS_TEXT` and share-sheet entry points. With Shizuku running and authorized, clipboard reads and text writes also work in the background.
- `ACTION_SEND` accepts any single document MIME type. The picker uses `ACTION_OPEN_DOCUMENT`; persistable URI permissions and `ContentResolver` streams avoid broad storage permissions.
- Received files are saved to `Download/xtrans` by default. Android 10+ uses `MediaStore`, while older versions require the storage permission. `ACTION_OPEN_DOCUMENT_TREE` selects a custom folder and the app verifies persistent write access before enabling it.
- Rust owns BLE fragmentation, reassembly, credit flow control, and session encryption. Kotlin forwards raw GATT writes and notifications.
- NSD supplies discovered peers. The mobile engine connects through QUIC using the shared LAN session implementation.
- File offers are accepted automatically only when the auto-receive switch is enabled; otherwise the UI asks before streaming begins.
- The JVM encoding test loads the host `libxtrans_mobile.so` through JNA:

```sh
export ANDROID_HOME=/opt/android-sdk
gradle -p android-native :core:testReleaseUnitTest
```
