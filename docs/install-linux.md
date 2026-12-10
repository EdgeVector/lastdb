# Install on Linux

Linux is not a supported alpha platform yet. There is no Linux release, no
Homebrew formula and no signed update list for Linux. You can build `lastdb`
and `lastdbd` from source and use the app developer tools. CI runs the steps
below on every change to the node or to these docs, on x86_64 and aarch64
Ubuntu 24.04.

## What works

- `lastdb --version` and `lastdbd --version`.
- The developer quickstart in [develop-app.md](develop-app.md): `lastdb dev init`,
  `lastdb dev up`, `lastdb dev install`, `lastdb dev exec` and `lastdb dev down`.
  CI runs the starter app's write and read-back round trip.

## What does not work yet

- `lastdb setup` and `lastdb upgrade`. They install a release from the signed
  update list, which has no Linux build. A systemd user unit exists in the
  code, but it is not tested.
- Installing apps from the App Registry on a long-lived home. Only the isolated
  `lastdb dev` nodes are proven on Linux.
- App sandboxing. On macOS an installed app runs inside a Seatbelt sandbox.
  Linux has no sandbox, so an app you run there has your user's file access.
  Run only code you trust.

## Requirements

- x86_64 or aarch64 Linux with glibc (Ubuntu 22.04 or newer, or similar).
- A C compiler and `pkg-config` (`sudo apt install build-essential pkg-config`).
- [Rust](https://rustup.rs/). The repository pins its toolchain in
  `rust-toolchain.toml`, and rustup installs it on first build.
- Python 3 and [Bun](https://bun.sh/) 1.2 or newer, for the developer tools.

## Install

```sh
git clone https://github.com/EdgeVector/lastdb
cd lastdb
cargo install --locked --path lastdb_node --bin lastdb --bin lastdbd --root ~/.local
export PATH="$HOME/.local/bin:$PATH"
lastdb --version
```

Keep `lastdb` and `lastdbd` in the same directory. `lastdb dev` starts the
`lastdbd` that sits next to it. The first build takes several minutes.

## Try it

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
