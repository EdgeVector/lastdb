"""A relay address that the proofs can shut, to cut one node off from its relay while it runs."""
import http.server
import json
import threading
import time
import urllib.error
import urllib.request

DROPPED = ("host", "connection", "content-length", "accept-encoding", "transfer-encoding", "content-encoding")


class Gate:
    """A relay address that can be shut: a request passes to the relay while it is open, and gets 503 while shut.

    A plain-HTTP relay (the reference relay) names its own address in the URLs it hands out for files. The gate
    puts its own address there, so those requests pass through it too: a node takes a plain-HTTP file URL only
    from the address it syncs with.

    It can also answer late: the next `late` listings of streams (`log/streams`) each wait `delay` seconds
    before they pass. That is a relay that answers every call, slowly, as a distant relay does for a
    database with many members.

    It can hold: while `hang` is true, every request waits (up to 120 s) before it passes, and
    it is released at once when `hang` turns false. That is a relay that does not answer, as a peer
    on a dead path does not: the node's own call timeout (30 s) is what ends each call.

    It can refuse a part of the relay: a request whose path holds one of `refused` gets 503 while the rest
    passes. With `("/log/read",)` a node lists the streams and sends its entries, and cannot read the
    entries of any stream, so it does not learn that it is behind.

    It can answer as a relay that holds an entry from a newer LastDB: while `newer_kind_database` names a
    database, the first entry of each `log/read` answer for it that holds entries names a kind no LastDB
    knows. `newer_kind_answers` counts them.

    It can shut itself: `shut_when` is asked before each request, and the gate shuts when it says so.
    With a test of the node's log, the relay goes away at a known step of the node, and not a moment later.
    """

    def __init__(self, upstream):
        gate = self
        self.upstream, self.open = upstream.rstrip("/"), True
        self.late, self.delay = 0, 0.0
        self.hang = False
        self.refused, self.shut_when = (), None
        self.upgrade_database, self.upgrade_refusals = None, 0
        self.newer_kind_database, self.newer_kind_answers = None, 0
        self.own_urls = self.upstream.startswith("http://")

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_):
                pass

            def pass_on(self):
                body = self.body()
                if gate.open and gate.shut_when is not None and gate.shut_when():
                    gate.open, gate.shut_when = False, None
                held = time.monotonic()
                while gate.hang and time.monotonic() - held < 120:
                    time.sleep(0.2)
                if not gate.open or any(part in self.path for part in gate.refused):
                    return self.answer(503, {}, b'{"code":"unavailable"}')
                if (gate.upgrade_database is not None and self.path.endswith("/log/streams")
                        and self.headers.get("X-LastDB-Database-Id") == gate.upgrade_database):
                    gate.upgrade_refusals += 1
                    return self.answer(426, {}, b'{"code":"upgrade_required","field":"request.protocol","minimum_version":2}')
                if gate.late > 0 and "/log/streams" in self.path:
                    gate.late -= 1
                    time.sleep(gate.delay)
                headers = {name: value for name, value in self.headers.items() if name.lower() not in DROPPED}
                request = urllib.request.Request(gate.upstream + self.path, data=body, headers=headers,
                                                 method=self.command)
                try:
                    with urllib.request.urlopen(request, timeout=120) as reply:
                        found = reply.read()
                        if gate.own_urls:
                            found = found.replace(gate.upstream.encode(), gate.url.encode())
                        if (gate.newer_kind_database is not None and self.path.endswith("/log/read")
                                and self.headers.get("X-LastDB-Database-Id") == gate.newer_kind_database):
                            found = gate.with_newer_kind(found)
                        return self.answer(reply.status, reply.headers, found)
                except urllib.error.HTTPError as error:
                    return self.answer(error.code, error.headers, error.read())
                except OSError:
                    return self.answer(502, {}, b"")

            def body(self):
                """The request body: by its length, or in chunks."""
                if "chunked" not in (self.headers.get("Transfer-Encoding") or "").lower():
                    length = int(self.headers.get("Content-Length") or 0)
                    return self.rfile.read(length) if length else None
                found = b""
                while True:
                    size = int(self.rfile.readline().split(b";")[0].strip() or b"0", 16)
                    found += self.rfile.read(size)
                    self.rfile.readline()
                    if size == 0:
                        return found

            def answer(self, status, headers, body):
                self.send_response(status)
                for name, value in headers.items():
                    if name.lower() not in DROPPED:
                        self.send_header(name, value)
                self.send_header("Content-Length", str(len(body)))
                try:
                    self.end_headers()
                    if self.command != "HEAD":
                        self.wfile.write(body)
                except OSError:
                    # The node gave up on this answer and closed the connection.
                    self.close_connection = True

            do_GET = do_POST = do_PUT = do_HEAD = do_DELETE = pass_on

        def with_newer_kind(found):
            answer = json.loads(found)
            entry = next((item for item in answer.get("entries") or [] if "kind" in item), None)
            if entry is None:
                return found
            entry["kind"] = "tally"
            gate.newer_kind_answers += 1
            return json.dumps(answer).encode()

        self.with_newer_kind = with_newer_kind
        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
