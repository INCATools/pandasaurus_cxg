"""A static file server with HTTP range support, run as its own process by the remote tests.

It must not run inside the test process. h5py holds a global lock for the whole of a read,
including the HTTP request the reader makes; a server thread in the same process that started a
garbage collection and freed an h5py object would wait for that lock, while the reader waits for
the server: a deadlock that no real remote host can cause.

Usage: python range_server.py DIRECTORY [range|norange|flaky:N]
Prints the port it listens on, then serves until killed.
"""

import functools
import os
import re
import sys
import threading
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer


class RangeRequestHandler(SimpleHTTPRequestHandler):
    """Serve files with single-range ``Range`` support, which SimpleHTTPRequestHandler lacks."""

    accept_ranges = True

    def log_message(self, *args):
        pass

    def do_HEAD(self):
        self._serve(send_body=False)

    def do_GET(self):
        self._serve(send_body=True)

    def _serve(self, send_body: bool):
        path = self.translate_path(self.path)
        if not os.path.isfile(path):
            self.send_error(404)
            return
        size = os.path.getsize(path)
        start, end = 0, size - 1
        match = re.fullmatch(r"bytes=(\d+)-(\d*)", self.headers.get("Range") or "")
        if match and self.accept_ranges:
            start = int(match.group(1))
            end = min(int(match.group(2)) if match.group(2) else size - 1, size - 1)
            if start >= size:
                self.send_error(416)
                return
            self.send_response(206)
            self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
        else:
            self.send_response(200)
        if self.accept_ranges:
            self.send_header("Accept-Ranges", "bytes")
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(end - start + 1))
        self.end_headers()
        if send_body:
            with open(path, "rb") as f:
                f.seek(start)
                self.wfile.write(f.read(end - start + 1))


class NoRangeRequestHandler(RangeRequestHandler):
    """Ignores ``Range`` and never advertises range support: always sends the whole file."""

    accept_ranges = False


class FlakyRequestHandler(RangeRequestHandler):
    """Answers 503 to the first ``failures`` requests, then serves normally."""

    failures = 0
    seen = 0
    lock = threading.Lock()

    def _serve(self, send_body: bool):
        with FlakyRequestHandler.lock:
            FlakyRequestHandler.seen += 1
            fail = FlakyRequestHandler.seen <= FlakyRequestHandler.failures
        if fail:
            self.send_error(503)
        else:
            super()._serve(send_body)


class QuietHTTPServer(ThreadingHTTPServer):
    def handle_error(self, request, client_address):
        pass  # clients that stop reading early (a refused full download) break the pipe


def main(directory: str, mode: str = "range"):
    handler = RangeRequestHandler
    if mode == "norange":
        handler = NoRangeRequestHandler
    elif mode.startswith("flaky:"):
        FlakyRequestHandler.failures = int(mode.split(":", 1)[1])
        handler = FlakyRequestHandler
    server = QuietHTTPServer(("127.0.0.1", 0), functools.partial(handler, directory=directory))
    print(server.server_address[1], flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main(*sys.argv[1:])
