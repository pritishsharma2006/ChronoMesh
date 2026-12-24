"""Controlled private target for the disposable observability demonstration."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import time


class Receiver(BaseHTTPRequestHandler):
    failed = False

    def do_POST(self):
        first = self.headers.get("X-ChronoMesh-Attempt") == "1"
        status = 204
        if self.path == "/retry" and first:
            status = 503
        if self.path == "/reject" and not Receiver.failed:
            Receiver.failed = True
            status = 400
        if self.path == "/long" or (self.path == "/crash" and first):
            time.sleep(3)
        self.send_response(status)
        self.end_headers()


ThreadingHTTPServer(("0.0.0.0", 8090), Receiver).serve_forever()
