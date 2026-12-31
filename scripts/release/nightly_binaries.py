"""Check, strip, and sign the built LastDB programs of one release target. Used by nightly_package.py."""

from __future__ import annotations

import json
import os
import subprocess

from macos_sign import apple_credentials, developer_id_sign

# Target -> (os, architecture) of the bundle manifest. The Linux builds are a preview.
TARGETS = {
    "aarch64-apple-darwin": ("darwin", "arm64"),
    "x86_64-unknown-linux-gnu": ("linux", "x86_64"),
    "aarch64-unknown-linux-gnu": ("linux", "aarch64"),
}
# The macOS signing modes. `ad-hoc` exists only for pull request builds, which cannot reach the
# Apple credentials of the `node-release` environment; every other run requires `developer-id`.
SIGNING = ("developer-id", "ad-hoc")
# ELF e_machine of each Linux target: EM_X86_64 and EM_AARCH64.
ELF_MACHINE = {"x86_64-unknown-linux-gnu": 62, "aarch64-unknown-linux-gnu": 183}


def is_mac(target):
    return TARGETS[target][0] == "darwin"


def manifest_signing(target, signing):
    """The only manifest `signing` value a bundle of this target may carry: `none` on Linux."""
    if target not in TARGETS:
        raise ValueError(f"{target} is not a release target")
    if not is_mac(target):
        return "none"
    if signing not in SIGNING:
        raise ValueError(f"The macOS signing mode {signing!r} is not one of {SIGNING}")
    if signing == "ad-hoc" and os.environ.get("GITHUB_EVENT_NAME") != "pull_request":
        raise ValueError("An ad-hoc macOS signature is allowed only in a pull request build")
    return signing


def validate_architecture(directory, target):
    if target not in TARGETS:
        raise ValueError(f"{target} is not a release target")
    for name in ("lastdb", "lastdbd"):
        with (directory / name).open("rb") as stream:
            header = stream.read(20)
        if is_mac(target):
            # A 64-bit Mach-O for arm64 (CPU_TYPE_ARM64).
            valid = header[:4] == b"\xcf\xfa\xed\xfe" and int.from_bytes(header[4:8], "little") == 0x100000c
        else:
            # A 64-bit little-endian ELF for this machine.
            valid = (header[:6] == b"\x7fELF\x02\x01"
                     and int.from_bytes(header[18:20], "little") == ELF_MACHINE[target])
        if not valid:
            raise ValueError(f"The executable {name} does not match {target}")


def check_hardware_aes(bin_dir):
    """aes and polyval must have been compiled with their ARMv8 backend cfgs.

    The binary cannot show it: the Apple target enables `aes` statically, so the backend inlines
    and leaves no symbol, and ring and aws-lc carry AES instructions of their own. Cargo's
    fingerprint of the newest build of each crate records the rustflags it used.
    """
    for crate, cfg in (("aes", "aes_armv8"), ("polyval", "polyval_armv8")):
        prints = list((bin_dir / ".fingerprint").glob(f"{crate}-*/lib-{crate}.json"))
        if not prints:
            raise RuntimeError(f"no cargo fingerprint of {crate} under {bin_dir}")
        newest = max(prints, key=lambda p: p.stat().st_mtime)
        flags = json.loads(newest.read_text()).get("rustflags", [])
        if not any(a == "--cfg" and b == cfg for a, b in zip(flags, flags[1:])):
            raise RuntimeError(f"{crate} was built without --cfg {cfg} (rustflags {flags}); "
                               "check .cargo/config.toml")


def _check_mac_links(path):
    otool = subprocess.check_output(["/usr/bin/otool", "-L", str(path)], text=True, timeout=30)
    non_system = [
        ln.strip().split()[0]
        for ln in otool.splitlines()[1:]
        if ln.strip() and not ln.strip().startswith(("/usr/lib/", "/System/Library/"))
    ]
    if non_system:
        raise RuntimeError(f"{path} links non-system libraries: {non_system}")


def _check_linux_links(path):
    done = subprocess.run(["ldd", "-r", str(path)], capture_output=True, text=True, timeout=60)
    text = done.stdout + done.stderr
    if done.returncode or "not found" in text or "undefined symbol" in text:
        raise RuntimeError(f"{path} does not load on this system: {text.strip()[:500]}")
    # Only the C runtime. Any other library would be one more thing to install first.
    allowed = ("linux-vdso", "libc.so", "libm.so", "libgcc_s.so", "libdl.so", "libpthread.so",
               "librt.so", "ld-linux")
    names = [ln.split()[0].rsplit("/", 1)[-1] for ln in done.stdout.splitlines() if ln.strip()]
    extra = [name for name in names if not name.startswith(allowed)]
    if extra:
        raise RuntimeError(f"{path} links libraries outside the C runtime: {extra}")


def finish(bin_dir, target, macos_signing, dev_only):
    """Strip both programs, check what they link, and sign them on macOS. Returns the manifest signing."""
    paths = [bin_dir / name for name in ("lastdb", "lastdbd")]
    for path in paths:
        subprocess.run(["/usr/bin/strip", str(path)], check=True, timeout=60)
        (_check_mac_links if is_mac(target) else _check_linux_links)(path)
    signing = manifest_signing(target, macos_signing)
    if signing == "developer-id":
        developer_id_sign(paths, apple_credentials())
        if dev_only:
            subprocess.run([str(bin_dir / "lastdbd"), "--dev-only-build"], check=True, timeout=15)
    elif signing == "ad-hoc":
        for path in paths:
            subprocess.run(["/usr/bin/codesign", "--force", "--sign", "-", str(path)], check=True, timeout=60)
            subprocess.run(["/usr/bin/codesign", "--verify", "--strict", str(path)], check=True, timeout=60)
    return signing
