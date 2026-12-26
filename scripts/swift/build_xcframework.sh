#!/usr/bin/env bash
# Build LastDBFFI.xcframework for iOS device, iOS simulator, and macOS (Apple Silicon),
# and refresh the UniFFI Swift bindings under swift/Sources/LastDBUniFFI/.
#
# Usage:
#   scripts/swift/build_xcframework.sh [--profile debug|release] [--out DIR]
#
# Environment:
#   IPHONEOS_DEPLOYMENT_TARGET  (default 17.0)
#   MACOSX_DEPLOYMENT_TARGET    (default 14.0)
#   CARGO_BUILD_JOBS            (optional)
set -euo pipefail

profile=release
out=""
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
    -h|--help)
      sed -n '2,12p' "$0"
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

root="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$root"

out="${out:-$root/swift/LastDBFFI.xcframework}"
bindings_out="$root/swift/Sources/LastDBUniFFI"
stage="${RUNNER_TEMP:-${TMPDIR:-/tmp}}/lastdb-xcframework-$$"
rm -rf "$stage"
mkdir -p "$stage/headers" "$stage/libs" "$stage/bindings"

export IPHONEOS_DEPLOYMENT_TARGET="${IPHONEOS_DEPLOYMENT_TARGET:-17.0}"
export MACOSX_DEPLOYMENT_TARGET="${MACOSX_DEPLOYMENT_TARGET:-14.0}"

cargo_profile_args=()
if [[ "$profile" == "release" ]]; then
  cargo_profile_args+=(--release)
fi
lib_subdir="$profile"

echo "::group::Rust targets"
rustup target add aarch64-apple-ios aarch64-apple-ios-sim aarch64-apple-darwin
echo "::endgroup::"

build_target() {
  local triple="$1"
  local sdk="$2"
  local sdkroot
  sdkroot="$(xcrun --sdk "$sdk" --show-sdk-path)"
  echo "::group::Build lastdb_ffi ($triple, $profile)"
  SDKROOT="$sdkroot" cargo build -p lastdb_ffi --features embedded --locked \
    --target "$triple" ${cargo_profile_args[@]+"${cargo_profile_args[@]}"}
  echo "::endgroup::"
  cp "target/$triple/$lib_subdir/liblastdb_ffi.a" "$stage/libs/liblastdb_ffi-$triple.a"
}

build_target aarch64-apple-ios-sim iphonesimulator
build_target aarch64-apple-ios iphoneos
build_target aarch64-apple-darwin macosx

echo "::group::Generate UniFFI Swift bindings"
# Bindings are identical across Apple targets; use the simulator library.
cargo run -p lastdb_ffi --bin uniffi-bindgen --features bindgen --locked -- \
  generate --language swift --out-dir "$stage/bindings" --no-format \
  "target/aarch64-apple-ios-sim/$lib_subdir/liblastdb_ffi.a"
test -s "$stage/bindings/lastdb_ffi.swift"
test -s "$stage/bindings/lastdb_ffiFFI.h"
test -s "$stage/bindings/lastdb_ffiFFI.modulemap"
echo "::endgroup::"

# Rename the clang module so the SPM binaryTarget can be LastDBFFI.
sed 's/lastdb_ffiFFI/LastDBFFI/g' "$stage/bindings/lastdb_ffi.swift" \
  > "$stage/bindings/lastdb_ffi.patched.swift"
cat > "$stage/headers/module.modulemap" <<'EOF'
module LastDBFFI {
    header "lastdb_ffiFFI.h"
    export *
    use "Darwin"
    use "_Builtin_stdbool"
    use "_Builtin_stdint"
}
EOF
cp "$stage/bindings/lastdb_ffiFFI.h" "$stage/headers/lastdb_ffiFFI.h"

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
  grantRenewing
do
  grep -q "$symbol" "$bindings_out/lastdb_ffi.swift" || {
    echo "missing Swift symbol $symbol" >&2
    exit 1
  }
done

echo "Wrote $out"
echo "Wrote $bindings_out/lastdb_ffi.swift"
