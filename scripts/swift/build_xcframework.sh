#!/usr/bin/env bash
# Build LastDBFFI.xcframework for iOS device, iOS simulator, and macOS (Apple Silicon),
# and refresh the UniFFI Swift bindings under swift/Sources/LastDBUniFFI/.
#
# Usage:
#   scripts/swift/build_xcframework.sh [--profile debug|release] [--out DIR]
#   scripts/swift/build_xcframework.sh [--profile debug|release] --slice TARGET --out DIR
#   scripts/swift/build_xcframework.sh --assemble DIR [--out DIR]
#   scripts/swift/build_xcframework.sh --features direct-r2-dev [...]
#
# CI builds the three slices on separate runners and then assembles them.
# Default builds stay on `--features embedded` only. Pass `--features direct-r2-dev`
# (or set LASTDB_FFI_FEATURES=direct-r2-dev) to opt into DEV direct-R2 until Phase 5.
#
# Environment:
#   IPHONEOS_DEPLOYMENT_TARGET  (default 17.0)
#   MACOSX_DEPLOYMENT_TARGET    (default 14.0)
#   CARGO_BUILD_JOBS            (optional)
#   CARGO_TARGET_DIR            (optional)
#   LASTDB_FFI_FEATURES         (optional; comma-separated extras, e.g. direct-r2-dev)
set -euo pipefail

profile=release
out=""
slice=""
assemble=""
extra_features="${LASTDB_FFI_FEATURES:-}"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --profile)
      profile="${2:?}"
      shift 2
      ;;
    --out)
      out="${2:?}"
      shift 2
      ;;
    --slice)
      slice="${2:?}"
      shift 2
      ;;
    --assemble)
      assemble="${2:?}"
      shift 2
      ;;
    --features)
      extra_features="${2:?}"
      shift 2
      ;;
    -h|--help)
      sed -n '2,20p' "$0"
      exit 0
      ;;
    *)
      echo "unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

if [[ "$profile" != "debug" && "$profile" != "release" ]]; then
  echo "profile must be debug or release" >&2
  exit 2
fi
if [[ -n "$slice" && ( -z "$out" || -n "$assemble" ) ]]; then
  echo "--slice requires --out and cannot be combined with --assemble" >&2
  exit 2
fi

root="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$root"

bindings_out="$root/swift/Sources/LastDBUniFFI"
stage="$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/lastdb-xcframework.XXXXXX")"
trap 'rm -rf "$stage"' EXIT
mkdir -p "$stage/headers" "$stage/libs" "$stage/bindings"
target_dir="${CARGO_TARGET_DIR:-$root/target}"
case "$target_dir" in
  /*) ;;
  *) target_dir="$root/$target_dir" ;;
esac

export IPHONEOS_DEPLOYMENT_TARGET="${IPHONEOS_DEPLOYMENT_TARGET:-17.0}"
export MACOSX_DEPLOYMENT_TARGET="${MACOSX_DEPLOYMENT_TARGET:-14.0}"

cargo_profile_args=()
if [[ "$profile" == "release" ]]; then
  cargo_profile_args+=(--release)
fi

# Always compile the in-process embedded node. Extra features are opt-in.
ffi_features="embedded"
if [[ -n "$extra_features" ]]; then
  ffi_features="embedded,${extra_features}"
fi
bindgen_features="${ffi_features},bindgen"
direct_r2_enabled=0
case ",${extra_features}," in
  *,direct-r2-dev,*) direct_r2_enabled=1 ;;
esac

build_target() {
  local triple="$1"
  local sdk sdkroot
  case "$triple" in
    aarch64-apple-ios) sdk=iphoneos ;;
    aarch64-apple-ios-sim) sdk=iphonesimulator ;;
    aarch64-apple-darwin) sdk=macosx ;;
    *)
      echo "unsupported target: $triple" >&2
      exit 2
      ;;
  esac
  sdkroot="$(xcrun --sdk "$sdk" --show-sdk-path)"
  rustup target add "$triple"
  echo "::group::Build lastdb_ffi ($triple, $profile, features=$ffi_features)"
  if [[ "$triple" == "aarch64-apple-darwin" && "$(uname -m)" == "arm64" ]]; then
    # Build natively so the binding generator can reuse the macOS artifacts.
    # Cargo still applies the target-specific rustflags from .cargo/config.toml.
    SDKROOT="$sdkroot" cargo build -p lastdb_ffi --lib --features "$ffi_features" --locked \
      ${cargo_profile_args[@]+"${cargo_profile_args[@]}"}
    cp "$target_dir/$profile/liblastdb_ffi.a" "$stage/libs/liblastdb_ffi-$triple.a"
  else
    SDKROOT="$sdkroot" cargo build -p lastdb_ffi --lib --features "$ffi_features" --locked \
      --target "$triple" ${cargo_profile_args[@]+"${cargo_profile_args[@]}"}
    cp "$target_dir/$triple/$profile/liblastdb_ffi.a" "$stage/libs/liblastdb_ffi-$triple.a"
  fi
  echo "::endgroup::"
}

generate_bindings() {
  echo "::group::Generate UniFFI Swift bindings"
  # Bindings are identical across Apple targets.
  cargo run -p lastdb_ffi --bin uniffi-bindgen --features "$bindgen_features" --locked -- \
    generate --language swift --out-dir "$stage/bindings" --no-format "$1"
  test -s "$stage/bindings/lastdb_ffi.swift"
  test -s "$stage/bindings/lastdb_ffiFFI.h"
  test -s "$stage/bindings/lastdb_ffiFFI.modulemap"
  echo "::endgroup::"
}

if [[ -n "$slice" ]]; then
  build_target "$slice"
  mkdir -p "$out"
  cp "$stage/libs/liblastdb_ffi-$slice.a" "$out/"
  if [[ "$slice" == "aarch64-apple-darwin" ]]; then
    generate_bindings "$stage/libs/liblastdb_ffi-$slice.a"
    cp "$stage/bindings/lastdb_ffi.swift" \
       "$stage/bindings/lastdb_ffiFFI.h" \
       "$stage/bindings/lastdb_ffiFFI.modulemap" "$out/"
  fi
  echo "Wrote $slice to $out"
  exit 0
fi

if [[ -n "$assemble" ]]; then
  for triple in aarch64-apple-ios aarch64-apple-ios-sim aarch64-apple-darwin; do
    cp "$assemble/liblastdb_ffi-$triple.a" "$stage/libs/"
  done
  cp "$assemble/lastdb_ffi.swift" "$assemble/lastdb_ffiFFI.h" \
     "$assemble/lastdb_ffiFFI.modulemap" "$stage/bindings/"
else
  build_target aarch64-apple-ios-sim
  build_target aarch64-apple-ios
  build_target aarch64-apple-darwin
  generate_bindings "$stage/libs/liblastdb_ffi-aarch64-apple-ios-sim.a"
fi

# Rename the clang module so the SPM binaryTarget can be LastDBFFI.
sed 's/lastdb_ffiFFI/LastDBFFI/g' "$stage/bindings/lastdb_ffi.swift" \
  > "$stage/bindings/lastdb_ffi.patched.swift"
sed 's/module lastdb_ffiFFI/module LastDBFFI/' "$stage/bindings/lastdb_ffiFFI.modulemap" \
  > "$stage/headers/module.modulemap"
cp "$stage/bindings/lastdb_ffiFFI.h" "$stage/headers/lastdb_ffiFFI.h"

out="${out:-$root/swift/LastDBFFI.xcframework}"
case "$(basename "$out")" in
  *.xcframework) ;;
  *)
    echo "output must end in .xcframework: $out" >&2
    exit 2
    ;;
esac

echo "::group::Assemble LastDBFFI.xcframework"
rm -rf "$out"
xcodebuild -create-xcframework \
  -library "$stage/libs/liblastdb_ffi-aarch64-apple-ios.a" \
  -headers "$stage/headers" \
  -library "$stage/libs/liblastdb_ffi-aarch64-apple-ios-sim.a" \
  -headers "$stage/headers" \
  -library "$stage/libs/liblastdb_ffi-aarch64-apple-darwin.a" \
  -headers "$stage/headers" \
  -output "$out"
echo "::endgroup::"

python3 - "$out" <<'PY'
import pathlib
import plistlib
import sys

root = pathlib.Path(sys.argv[1])
with (root / "Info.plist").open("rb") as handle:
    libraries = plistlib.load(handle)["AvailableLibraries"]
actual = sorted(
    (
        item["SupportedPlatform"],
        item.get("SupportedPlatformVariant", ""),
        tuple(item["SupportedArchitectures"]),
    )
    for item in libraries
)
expected = sorted([
    ("ios", "", ("arm64",)),
    ("ios", "simulator", ("arm64",)),
    ("macos", "", ("arm64",)),
])
if actual != expected:
    raise SystemExit(f"unexpected XCFramework slices: {actual}")
for item in libraries:
    headers = root / item["LibraryIdentifier"] / item["HeadersPath"]
    for name in ("lastdb_ffiFFI.h", "module.modulemap"):
        if not (headers / name).is_file():
            raise SystemExit(f"missing {headers / name}")
print("XCFramework contains iOS device, iOS simulator, and macOS arm64 slices")
PY

mkdir -p "$bindings_out"
cp "$stage/bindings/lastdb_ffi.patched.swift" "$bindings_out/lastdb_ffi.swift"

# Symbol smoke check against the committed / refreshed bindings.
for symbol in \
  catchUpInProcess \
  pairingStart \
  pairingCommit \
  openWithSeed \
  recoveryPhrase \
  confirmRecoveryPhrase \
  createDatabase \
  listDatabases \
  putRecord \
  getRecord \
  listRecords \
  readOriginal \
  readInline \
  restoreFromRecoveryPhrase \
  deviceId \
  connectDev \
  spoolPending \
  shareLink \
  grantRenewing \
  openDirectR2 \
  openWithSeedDirectR2 \
  restoreFromRecoveryPhraseDirectR2 \
  DirectR2DevConfig
do
  grep -q "$symbol" "$bindings_out/lastdb_ffi.swift" || {
    echo "missing Swift symbol $symbol" >&2
    exit 1
  }
done

if [[ "$direct_r2_enabled" -eq 1 ]]; then
  echo "direct-r2-dev feature enabled for this XCFramework build"
fi

echo "Wrote $out"
echo "Wrote $bindings_out/lastdb_ffi.swift"
