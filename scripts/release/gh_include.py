"""Split `gh api --include` stdout into the last HTTP envelope and its body."""

from __future__ import annotations

import re


def _uint(text):
    if isinstance(text, str) and re.fullmatch(r"[0-9]{1,12}", text):
        return int(text)
    return None


def _one_envelope(data):
    """One leading HTTP envelope, or None when `data` does not start with one."""
    if not data.startswith(b"HTTP/"):
        return None
    split_at, separator = None, None
    for candidate in (b"\r\n\r\n", b"\n\n"):
        idx = data.find(candidate)
        if idx != -1 and (split_at is None or idx < split_at):
            split_at, separator = idx, candidate
    if split_at is None:
        return None
    head, rest = data[:split_at], data[split_at + len(separator):]
    lines = head.splitlines()
    if not re.match(rb"HTTP/[0-9.]+ [1-5][0-9]{2}\b", lines[0]):
        return None
    headers = {}
    for line in lines[1:]:
        key, sep, value = line.partition(b":")
        if sep:
            headers[key.strip().lower().decode("ascii", errors="replace")] = (
                value.strip().decode("ascii", errors="replace"))
    return headers, rest


def _http_envelope(raw):
    """Headers and body from `gh api --include`, or `(None, raw)` when stdout is not an HTTP envelope.

    Redirects and `--include` pagination can print more than one status block. The rate-limit
    headers and the JSON body belong to the last block, not the first.
    """
    if not isinstance(raw, (bytes, bytearray)):
        return None, raw
    data = bytes(raw)
    parsed = _one_envelope(data)
    if parsed is None:
        return None, raw
    headers, rest = parsed
    while True:
        nxt = rest.lstrip(b"\r\n")
        if not nxt.startswith(b"HTTP/"):
            return headers, rest
        again = _one_envelope(nxt)
        if again is None:
            return headers, rest
        headers, rest = again


def _status_line(raw):
    if not isinstance(raw, (bytes, bytearray)):
        return None
    data = bytes(raw)
    _, body = _http_envelope(data)
    if body is data or len(body) > len(data):
        return None
    prefix = data[:len(data) - len(body)]
    found = re.findall(br"HTTP/[0-9.]+ ([1-5][0-9]{2})\b", prefix)
    return int(found[-1]) if found else None
