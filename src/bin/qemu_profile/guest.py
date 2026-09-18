"""Fixed-size continuity workload; only the identity token varies per boot."""
import hashlib
import http.server
import json
import os
import uuid

memory = hashlib.shake_256(b"haas-profile-memory-v1").digest(64 * 1024 * 1024)
path = "/tmp/haas-profile-data"
with open(path, "wb") as target:
    target.write(hashlib.shake_256(b"haas-profile-file-v1").digest(8 * 1024 * 1024))
    target.flush()
    os.fsync(target.fileno())
token = uuid.uuid4().hex


class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        with open(path, "rb") as source:
            disk_hash = hashlib.sha256(source.read()).hexdigest()
        body = json.dumps({
            "pid": os.getpid(), "token": token,
            "memory_sha256": hashlib.sha256(memory).hexdigest(),
            "file_sha256": disk_hash,
        }, sort_keys=True).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


http.server.HTTPServer(("127.0.0.1", 18767), Handler).serve_forever()
