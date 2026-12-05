# Release build and installation

## Version source

The workspace version in the root `Cargo.toml` is the only release version:

```toml
[workspace.package]
version = "0.1.0"
```

Every Cargo package and the Android `versionName` inherit this value. The workflow reads it with Python's `tomllib`, then names the archive and checksum with that version.

## GitHub Actions

The workflow in `.github/workflows/release.yml` runs on pushes to `master` or `main`, on `v*` tags, on pull requests, and through manual dispatch. Each run performs these steps:

1. Check formatting, clippy warnings, and the workspace tests.
2. Build `xtransd`, `xtrans-relay`, and `xtrans-relay-token` in release mode.
3. Package the binaries with `install.sh`, the systemd unit files, documentation, and the license.
4. Upload `xtrans-<version>-x86_64-unknown-linux-gnu.tar.gz` and its `.sha256` file as workflow artifacts.

The workflow does not create a GitHub Release and does not publish the archive to a repository. Artifacts remain attached to the workflow run for 14 days.

## Install directly from GitHub

Run the repository installer without cloning first:

```sh
curl -fsSL https://raw.githubusercontent.com/zhangnjsd/xtrans/master/install.sh | bash
```

The script downloads the `master` source archive, builds the release binaries, and installs the user service. This mode requires Rust, `pkg-config`, and the dbus development files. Set `XTRANS_REF` to a tag or commit to select another revision. Set `XTRANS_ARCHIVE_URL` to a prebuilt `.tar.gz` URL to skip the source build; the archive must contain `bin/xtransd`, `packaging/systemd/xtransd.service`, and `packaging/systemd/xtransd-session` under one top-level directory.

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
