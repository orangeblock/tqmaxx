# Dev server: Python's http.server with two changes.
# - A listen backlog of 128. The stock backlog is 5, and a page load requests every ES module
#   at once over HTTP/1.0 (one connection each), so macOS resets the connections that overflow.
# - Cache-Control: no-cache, so the browser revalidates edited modules on every load.
# Usage: python3 scripts/serve.py [port]   (default 8000)

import functools
import http.server
import socket
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


class Handler(http.server.SimpleHTTPRequestHandler):
    def end_headers(self):
        self.send_header('Cache-Control', 'no-cache')
        super().end_headers()


class Server(http.server.ThreadingHTTPServer):
    address_family = socket.AF_INET6
    request_queue_size = 128

    # accept IPv4 too, as the stock server does, so both localhost and 127.0.0.1 work
    def server_bind(self):
        self.socket.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
        super().server_bind()


port = int(sys.argv[1]) if len(sys.argv) > 1 else 8000
with Server(('::', port), functools.partial(Handler, directory=str(ROOT))) as server:
    print(f'Serving {ROOT} on http://localhost:{port}', flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
