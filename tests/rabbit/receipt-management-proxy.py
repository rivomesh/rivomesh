"""Read-only management ingress for the disposable RabbitMQ quorum fixture."""

from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BROKERS = ("rabbit-a", "rabbit-b", "rabbit-c")
MAX_BODY = 128 * 1024


class ManagementProxy(BaseHTTPRequestHandler):
    def do_GET(self):
        if not self.path.startswith(("/api/overview", "/api/queues/")):
            self.send_error(404)
            return
        for member in BROKERS:
            connection = HTTPConnection(member, 15672, timeout=1)
            try:
                connection.request("GET", self.path, headers={
                    "Authorization": self.headers.get("Authorization", ""),
                    "Accept": "application/json",
                })
                response = connection.getresponse()
                if response.status not in (200, 401, 403, 404):
                    continue
                body = response.read(MAX_BODY + 1)
                if len(body) > MAX_BODY:
                    continue
            except OSError:
                continue
            finally:
                connection.close()
            self.send_response(response.status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        self.send_error(503)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8080), ManagementProxy).serve_forever()
