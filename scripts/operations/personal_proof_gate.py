"""A relay address that the proofs can shut, to cut one node off from its relay while it runs."""
import http.server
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
    """

    def __init__(self, upstream):
        gate = self
        self.upstream, self.open = upstream.rstrip("/"), True
        self.late, self.delay = 0, 0.0
        self.own_urls = self.upstream.startswith("http://")

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_):
                pass

            def pass_on(self):
                body = self.body()
                if not gate.open:
                    return self.answer(503, {}, b'{"code":"unavailable"}')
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

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
