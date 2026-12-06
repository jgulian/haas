import itertools
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from channel import Channel

CHANNEL_NAME = "harness"
ADDRESS = ("127.0.0.1", 8081)


def main():
    loaded, loading = os.pipe()
    if os.fork():
        os.close(loading)
        os._exit(0 if os.read(loaded, 1) else 1)
    os.close(loaded)
    os.setsid()

    channel = Channel(CHANNEL_NAME)
    pending = {}
    pending_lock = threading.Lock()
    ids = itertools.count(1)

    def receive_replies():
        while True:
            reply = channel.receive()
            request_id = reply["id"]
            with pending_lock:
                slot = pending.pop(request_id, None)
            if slot is not None:
                event, box = slot
                box.append(reply)
                event.set()

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def _forward(self):
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length) if length > 0 else b""
            event = threading.Event()
            box = []
            with pending_lock:
                request_id = next(ids)
                pending[request_id] = (event, box)
            channel.send(
                {
                    "id": request_id,
                    "method": self.command,
                    "path": self.path,
                    "headers": [[k, v] for k, v in self.headers.items()],
                    "body": body,
                }
            )
            event.wait()
            reply = box[0]
            response_body = reply["body"]
            self.send_response(reply["status"])
            for name, value in reply["headers"]:
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(response_body)))
            self.send_header("Connection", "close")
            self.end_headers()
            if response_body:
                self.wfile.write(response_body)

        do_GET = _forward
        do_POST = _forward
        do_PUT = _forward
        do_DELETE = _forward
        do_PATCH = _forward
        do_HEAD = _forward
        do_OPTIONS = _forward

        def log_message(self, format, *args):
            pass

    server = ThreadingHTTPServer(ADDRESS, Handler)
    threading.Thread(target=receive_replies, daemon=True).start()

    os.write(loading, b"\n")
    os.close(loading)

    server.serve_forever()


if __name__ == "__main__":
    main()
