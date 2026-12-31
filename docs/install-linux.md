# Install on Linux (preview)

LastDB on Linux is a **preview**. Every nightly release has `lastdb` and
`lastdbd` for x86_64 and aarch64, and an installed preview updates itself from
the signed release list. macOS on Apple silicon is the supported platform, so
keep your own copy of data you cannot lose.

> **Installed apps are not sandboxed on Linux.** On macOS an app runs inside a
> Seatbelt sandbox. On Linux it runs as a plain process with your user's file
> access, so it can also reach the owner socket, `~/.ssh` and the data of other
> apps. Install only apps you trust.

## Requirements

- x86_64 or aarch64 Linux with glibc 2.39 or newer: Ubuntu 24.04, Debian 13,
  Fedora 40, or later. CI builds and runs the release on Ubuntu 24.04. For an
  older system, [build from source](#build-from-source).
- systemd with a user session (`systemctl --user status` works).
- `curl`, `jq`, `tar` and `sha256sum` for the install step.

## Install

This reads the newest nightly from the release list, checks its hash, and lets
`lastdb setup` install it:

```sh
set -eu
target="$(uname -m)-unknown-linux-gnu"
work="$(mktemp -d)"
lists="$(curl -fsSL https://raw.githubusercontent.com/EdgeVector/lastdb/main/lastdb_node/environments.json |
  jq -er .environments.prod.node_index)"
curl -fsSL "$lists/nightly/$target.json" |
  jq -e '[.releases[] | select(.status == "active")][0]' > "$work/release.json"
curl -fL -o "$work/lastdb.tar.gz" "$(jq -r .archive_url "$work/release.json")"
echo "$(jq -r .archive_sha256 "$work/release.json")  $work/lastdb.tar.gz" | sha256sum -c
tar -xzf "$work/lastdb.tar.gz" -C "$work"
"$work/lastdb" setup --non-interactive --json
```

The Linux programs carry no code signature. To check where a download was
built, run `gh attestation verify "$work/lastdb.tar.gz" --repo EdgeVector/lastdb`.

Setup copies the programs into `~/.lastdb`, links `~/.local/bin/lastdb`, and
starts the node as a systemd user service. The node starts again when you log
in. To keep it running while you are logged out, and to start it at boot, run
`sudo loginctl enable-linger "$USER"`.

## Automatic updates

A systemd user timer, `lastdb-upgrade.timer`, checks the signed release list
every hour. It installs a newer release between 02:00 and 05:00 local time,
checks the node afterwards, and goes back to the earlier release when a check
fails. The preview follows the nightly channel it was installed from.

```sh
lastdb upgrade --status          # the running release, the channel and the last check
lastdb upgrade                   # update now
lastdb upgrade --set-auto off    # stop automatic updates
```

Installed apps do not update by themselves on Linux. Run
`lastdb app upgrade --all`.

## Remove the service

This stops the node and the update check. It keeps your data in `~/.lastdb`.

```sh
systemctl --user disable --now lastdb-upgrade.timer com.edgevector.lastdbd.service
```

## Limits of the preview

- No sandbox for installed apps, as described above.
- No automatic app updates.
- One LastDB home for each user: a second home would take over the update timer.
- No Homebrew formula and no `curl | sh` installer.

## Build from source

You need:

- x86_64 or aarch64 Linux with glibc (Ubuntu 22.04 or newer, or similar).
- A C compiler and `pkg-config` (`sudo apt install build-essential pkg-config`).
- [Rust](https://rustup.rs/). The repository pins its toolchain in
  `rust-toolchain.toml`, and rustup installs it on first build.
- Python 3 and [Bun](https://bun.sh/) 1.2 or newer, for the developer tools.

```sh
git clone https://github.com/EdgeVector/lastdb
cd lastdb
cargo install --locked --path lastdb_node --bin lastdb --bin lastdbd --root ~/.local
export PATH="$HOME/.local/bin:$PATH"
lastdb --version
```

Keep `lastdb` and `lastdbd` in the same directory. `lastdb dev` starts the
`lastdbd` that sits next to it. The first build takes several minutes.

### Try the developer tools

Follow [Create an app and write a record](develop-app.md#create-an-app-and-write-a-record).
The commands are the same on Linux:

```sh
lastdb dev init notes-demo
cd notes-demo
bun install
lastdb dev up
lastdb dev install owner .
lastdb dev exec --as-app notes-demo owner -- ./bin/notes-demo roundtrip 'Hello LastDB'
lastdb dev down
```

The app prints `Hello LastDB`.
