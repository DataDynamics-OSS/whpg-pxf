"""Stands in for the PXF Service in the regression tests, which run without one.

Answers every read with the rows 1,1 to 40,40, all of them to segment 0. Runs
on Python 2 (WarehousePG 6) and Python 3. If a test ends before it stops the
stub, the stub ends by itself, and the next start replaces it.

usage: pxf_stub.py start|stop PORT
"""
import os
import socket
import sys
import threading

try:
    from http.server import BaseHTTPRequestHandler, HTTPServer
    from socketserver import ThreadingMixIn
except ImportError:
    from BaseHTTPServer import BaseHTTPRequestHandler, HTTPServer
    from SocketServer import ThreadingMixIn

LIFETIME_SECONDS = 120
STOP_PATH = "/stop-pxf-stub"


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == STOP_PATH:
            os._exit(0)
        rows = ""
        if self.headers.get("X-GP-SEGMENT-ID") == "0":
            rows = "".join("%d,%d\n" % (n, n) for n in range(1, 41))
        self.send_response(200)
        self.send_header("Content-Length", str(len(rows)))
        self.end_headers()
        self.wfile.write(rows.encode("ascii"))

    def log_message(self, *args):
        pass


class Server(ThreadingMixIn, HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def stop(address):
    """Ends a stub that is running, and returns once it has closed the port."""
    try:
        connection = socket.create_connection(address, 5)
    except socket.error:
        return
    try:
        connection.sendall(("GET %s HTTP/1.0\r\n\r\n" % STOP_PATH).encode("ascii"))
        connection.recv(1)
    except socket.error:
        pass
    finally:
        connection.close()


command, address = sys.argv[1], ("127.0.0.1", int(sys.argv[2]))
stop(address)
if command == "stop":
    sys.exit(0)

server = Server(address, Handler)
# The port is open now. Return to the caller and serve from a child that holds
# none of its files, or pg_regress would wait for the child to end.
if os.fork():
    os._exit(0)
os.setsid()
null = os.open(os.devnull, os.O_RDWR)
for fd in (0, 1, 2):
    os.dup2(null, fd)
timer = threading.Timer(LIFETIME_SECONDS, os._exit, (0,))
timer.daemon = True
timer.start()
server.serve_forever()
