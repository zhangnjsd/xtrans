# Release build and installation

## Version source

The workspace version in the root `Cargo.toml` is the only release version:

```toml
[workspace.package]
version = "0.1.0"
```

Every Cargo package and the Android `versionName` inherit this value. The workflow reads it with Python's `tomllib`, then names the archive and checksum with that version.

## GitHub Actions

The workflow in `.github/workflows/release.yml` runs on pushes to `master` or `main`, on all tags, on pull requests, and through manual dispatch. Each run performs these steps:

1. Check formatting, clippy warnings, and the workspace tests.
2. Build `xtransd`, `xtrans-relay`, and `xtrans-relay-token` in release mode.
3. Package the binaries with `install.sh`, the systemd unit files, documentation, and the license.
4. Build and sign the Android APK for `arm64-v8a`, `armeabi-v7a`, and `x86_64`.
5. Upload `xtrans-<version>-x86_64-unknown-linux-gnu.tar.gz`, `xtrans-<version>-android.apk`, and their `.sha256` files as workflow artifacts.
6. On tag pushes or manual release dispatch, validate that the tag matches the workspace version and publish the files to a GitHub Release.

Artifacts remain attached to the workflow run for 14 days. Tag releases are public and can be installed directly with the curl command below.

## Android signing

The Android job reads four repository secrets:

| Secret | Purpose |
|--------|---------|
| `ANDROID_KEYSTORE_BASE64` | Base64-encoded release keystore |
| `ANDROID_KEYSTORE_PASSWORD` | Keystore password |
| `ANDROID_KEY_ALIAS` | Signing key alias |
| `ANDROID_KEY_PASSWORD` | Signing key password |

The workflow decodes the keystore into the runner's temporary directory and signs the APK through Gradle. It never writes the keystore or passwords to the repository or release assets. Keep a local backup of the keystore and its credentials; losing them prevents future APK updates from installing over existing releases.

## Android release asset

Download `xtrans-<version>-android.apk` from the GitHub Release and install it on the phone:

```sh
adb install -r xtrans-<version>-android.apk
```

The APK is signed with the repository release key and contains all three supported Android ABIs.

## Install directly from GitHub

Run the repository installer without cloning first:

```sh
curl -fsSL https://raw.githubusercontent.com/zhangnjsd/xtrans/master/install.sh | bash
```

On x86_64, the script downloads the latest GitHub Release archive and installs it. If no release asset is available, it downloads the selected ref, builds the release binaries, and installs the user service. Source builds require Rust, `pkg-config`, and the dbus development files. Set `XTRANS_SOURCE=1` to force a source build, `XTRANS_REF` to select a tag or commit, or `XTRANS_ARCHIVE_URL` to use a specific prebuilt `.tar.gz`; the archive must contain `bin/xtransd`, `packaging/systemd/xtransd.service`, and `packaging/systemd/xtransd-session` under one top-level directory.

## Install from an artifact

Download the archive and its checksum from the workflow run, verify it, then run the installer:

```sh
sha256sum -c xtrans-<version>-x86_64-unknown-linux-gnu.tar.gz.sha256
tar -xzf xtrans-<version>-x86_64-unknown-linux-gnu.tar.gz
cd xtrans-<version>-x86_64-unknown-linux-gnu
./install.sh
```

The installer requires a running systemd user manager and a graphical session. It installs these files:

| File | Purpose |
|------|---------|
| `~/.local/bin/xtransd` | Desktop daemon |
| `~/.local/libexec/xtransd-session` | Session environment wrapper |
| `~/.config/systemd/user/xtransd.service` | User service unit |

The installer stops an existing xtransd process before replacing the binary, imports the current graphical environment into the user manager, and enables and starts `xtransd.service`. Existing configuration, identity, trust records, and transfer history under `~/.local/share/xtrans` are preserved.

The service starts after `graphical-session.target` and runs without `--headless`, so the tray remains available. The wrapper locates the Wayland socket, X11 display, and session bus when the user manager did not inherit them or inherited stale values.

If the configured relay requires authentication, export `XTRANS_RELAY_TOKEN` before running the installer. The installer imports it into the user manager; the daemon reads it from the environment and never stores it in `config.toml`.

## Service commands

```sh
systemctl --user status xtransd.service
systemctl --user restart xtransd.service
systemctl --user stop xtransd.service
journalctl --user -u xtransd.service -f
```

To install and enable the service without starting it immediately, set `XTRANS_NO_START=1` when running `./install.sh`.

## Install from a source checkout

Build the release binaries first, then run the same installer:

```sh
just release
./install.sh
```

Set `XTRANS_BINARY` to use a binary outside the checkout or extracted package.
