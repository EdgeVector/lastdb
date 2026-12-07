# Install LastDB from the signed stable channel, then redeem $1.
# Any failure before the redeem line leaves the invite voucher unspent.
# LASTDB_MAILBOX is set only on that redeem line.
set -eu
unset LASTDB_MAILBOX
token=${1:?}
fail() {
  printf '%s; the invite was not spent\n' "$1" >&2
  exit 1
}
export LASTDB_ENV='%%ENV%%'
[ -n "${HOME:-}" ] || fail "HOME is required"
home=${LASTDB_HOME:-$HOME/.lastdb}
case "$(/usr/bin/uname -s)-$(/usr/bin/uname -m)" in
  Darwin-arm64) target=aarch64-apple-darwin ;;
  Linux-x86_64) target=x86_64-unknown-linux-gnu ;;
  Linux-aarch64|Linux-arm64) target=aarch64-unknown-linux-gnu ;;
  *) fail "no LastDB release exists for this machine" ;;
esac
url=
sha=
bytes=
lastdb_sha=
lastdb_size=
lastdbd_sha=
lastdbd_size=
signing=
case "$target" in
%%RELEASES%%
  *) fail "the signed stable list has no release for $target" ;;
esac
[ -n "$url" ] || fail "the signed stable list has no release for $target"
case "$signing" in
  developer-id|none) ;;
  *) fail "the signed release names an unknown signing mode" ;;
esac
if [ "$target" = "aarch64-apple-darwin" ] && [ "$signing" != "developer-id" ]; then
  fail "the Apple silicon release is not Developer ID signed"
fi
case "$url" in
  https://github.com/EdgeVector/lastdb/releases/download/*) ;;
  https://github.com/EdgeVector/homebrew-lastdb/releases/download/*) ;;
  *) fail "archive URL is not on the signed release channel" ;;
esac
suffix="/lastdb-${target}.tar.gz"
rest=${url%"$suffix"}
[ "$rest" != "$url" ] || fail "archive URL is not the signed archive for ${target}"
case "$url" in
  *'?'*|*'#'*|*' '*|*"'"*|*..*) fail "archive URL is not on the signed release channel" ;;
esac
digest() {
  if [ -x /usr/bin/shasum ]; then
    /usr/bin/shasum -a 256 "$1" | /usr/bin/awk '{print $1}'
  elif [ -x /usr/bin/sha256sum ]; then
    /usr/bin/sha256sum "$1" | /usr/bin/awk '{print $1}'
  else
    fail "no sha256 tool is available"
  fi
}
file_size() {
  /usr/bin/wc -c < "$1" | /usr/bin/tr -d ' '
}
same_pair() {
  dir=$1
  [ -f "$dir/lastdb" ] && [ ! -L "$dir/lastdb" ] \
    && [ -f "$dir/lastdbd" ] && [ ! -L "$dir/lastdbd" ] \
    && [ "$(file_size "$dir/lastdb")" = "$lastdb_size" ] \
    && [ "$(file_size "$dir/lastdbd")" = "$lastdbd_size" ] \
    && [ "$(digest "$dir/lastdb")" = "$lastdb_sha" ] \
    && [ "$(digest "$dir/lastdbd")" = "$lastdbd_sha" ]
}
notarized() {
  detail=$(/usr/sbin/spctl --assess --type open --context context:primary-signature -vv "$1" 2>&1) || return 1
  case "$detail" in
    *"source=Notarized Developer ID"*) return 0 ;;
    *) return 1 ;;
  esac
}
verify_signature() {
  if [ "$signing" != "developer-id" ]; then
    return 0
  fi
  /usr/bin/codesign --verify --strict "$1/lastdb" || fail "lastdb fails codesign --verify --strict"
  /usr/bin/codesign --verify --strict "$1/lastdbd" || fail "lastdbd fails codesign --verify --strict"
  notarized "$1/lastdb" || fail "lastdb is not notarized"
  notarized "$1/lastdbd" || fail "lastdbd is not notarized"
}
check_names() {
  /usr/bin/tar -tzf "$1" > "$tmp/names.txt" || fail "the archive cannot be read"
  names=$(/usr/bin/sed 's#^[.]/##' "$tmp/names.txt" | /usr/bin/grep -v '/$' | /usr/bin/grep -v '^$' | /usr/bin/sort || true)
  expected=$(printf '%s\n' lastdb lastdbd)
  [ "$names" = "$expected" ] || fail "the archive must hold exactly lastdb and lastdbd"
}
install_signed() {
  if [ -e "$home/current" ] || [ -L "$home/current" ]; then
    fail "this home already has a different LastDB"
  fi
  tmp=$(/usr/bin/mktemp -d "${TMPDIR:-/tmp}/lastdb-invite.XXXXXX") || fail "cannot create a temporary directory"
  trap '/bin/rm -rf "$tmp"' EXIT
  /usr/bin/curl --proto '=https' --tlsv1.2 --fail --location --retry 3 --retry-delay 1 \
    --output "$tmp/archive.tar.gz" "$url" || fail "the signed release archive did not download"
  [ "$(file_size "$tmp/archive.tar.gz")" = "$bytes" ] || fail "the archive size does not match the signed release"
  [ "$(digest "$tmp/archive.tar.gz")" = "$sha" ] || fail "the archive does not match the signed release hash"
  check_names "$tmp/archive.tar.gz"
  /bin/mkdir "$tmp/pair" || fail "cannot create a temporary directory"
  /usr/bin/tar -xzf "$tmp/archive.tar.gz" -C "$tmp/pair" || fail "the archive cannot be unpacked"
  same_pair "$tmp/pair" || fail "the unpacked binaries do not match the signed release"
  /bin/chmod 0555 "$tmp/pair/lastdb" "$tmp/pair/lastdbd" || fail "cannot set the mode on the signed binaries"
  verify_signature "$tmp/pair"
  "$tmp/pair/lastdb" service install || fail "LastDB install did not finish"
  [ -L "$home/current" ] || fail "LastDB install did not publish current/"
  same_pair "$home/current" || fail "the installed binaries do not match the signed release"
  [ -f "$home/current/release.json" ] || fail "current/ has no verified release.json"
  trap - EXIT
  /bin/rm -rf "$tmp"
}
if [ -L "$home/current" ] && same_pair "$home/current" && [ -f "$home/current/release.json" ]; then
  :
else
  install_signed
fi
bin=$home/current/lastdb
if [ ! -f "$home/identity.key" ]; then
  "$bin" setup || fail "LastDB setup did not create an identity"
fi
[ -f "$home/identity.key" ] || fail "no identity.key was created"
LASTDB_MAILBOX=1 "$bin" mailbox invite redeem "$token"
