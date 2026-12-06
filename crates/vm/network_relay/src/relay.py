import itertools
import json
import os
import socket
import sys
import threading

from channel import Channel

ADDRESS = ("127.0.0.1", 8080)
PIECE = 512 * 1024
MAX_HEAD = 64 * 1024


def main():
    with open(sys.argv[1], "r", encoding="utf-8") as handle:
        routes = json.load(handle)

    loaded, loading = os.pipe()
    if os.fork():
        os.close(loading)
        os._exit(0 if os.read(loaded, 1) else 1)
    os.close(loaded)
    os.setsid()

    listener = socket.create_server(ADDRESS)
    channel = Channel("network")
    os.write(loading, b"\n")
    os.close(loading)

    Relay(listener, channel, routes).serve()


def _match_host(pattern, host):
    host = host.lower()
    if "Exact" in pattern:
        return host == pattern["Exact"].lower()
    if "Subdomains" in pattern:
        return host.endswith("." + pattern["Subdomains"].lower())
    return False


def _match_route(route, method, path):
    matcher = route["matches"]
    if "Connect" in matcher:
        if method != "CONNECT" or ":" not in path:
            return False
        asked, asked_port = path.rsplit(":", 1)
        target = matcher["Connect"]
        return _match_host(target["host"], asked) and asked_port == str(target["port"])
    if "Path" in matcher:
        return method != "CONNECT" and path.startswith(matcher["Path"])
    return False


def _read_head(sock):
    buf = bytearray()
    while (end := buf.find(b"\r\n\r\n")) == -1:
        if len(buf) > MAX_HEAD:
            return None, 413
        chunk = sock.recv(4096)
        if not chunk:
            return None, None
        buf.extend(chunk)
    line_end = buf.find(b"\r\n")
    try:
        parts = buf[:line_end].decode("ascii").split(" ")
    except UnicodeDecodeError:
        return None, 400
    if len(parts) != 3 or not parts[2].startswith("HTTP/"):
        return None, 400
    return (parts[0], parts[1], end + 4, bytes(buf)), None


def _refuse(sock, status):
    try:
        sock.sendall(
            f"HTTP/1.1 {status} \r\ncontent-length: 0\r\nconnection: close\r\n\r\n".encode("ascii")
        )
    except OSError:
        pass
    sock.close()


class Relay:
    def __init__(self, listener, channel, routes):
        self._listener = listener
        self._channel = channel
        self._routes = routes
        self._lock = threading.Lock()
        self._ids = itertools.count(0)
        self._connections = {}

    def serve(self):
        threading.Thread(target=self._route, daemon=True).start()
        while True:
            sock, _ = self._listener.accept()
            threading.Thread(target=self._handle_client, args=(sock,), daemon=True).start()

    def _handle_client(self, sock):
        try:
            head, error = _read_head(sock)
        except OSError:
            sock.close()
            return
        if error is not None:
            _refuse(sock, error)
            return
        if head is None:
            sock.close()
            return

        method, path, head_end, raw = head
        matched = next((r for r in self._routes if _match_route(r, method, path)), None)
        if matched is None:
            _refuse(sock, 403 if method == "CONNECT" else 404)
            return

        if method == "CONNECT":
            try:
                sock.sendall(b"HTTP/1.1 200 Connection established\r\n\r\n")
            except OSError:
                sock.close()
                return
            initial = raw[head_end:]
        else:
            initial = raw

        machine = matched["machine"]
        port = matched["port"]
        with self._lock:
            conn_id = next(self._ids)
            key = (machine, conn_id, True)
            self._connections[key] = Connection(sock)

        self._channel.send({"type": "open", "machine": machine, "id": conn_id, "port": port})
        for offset in range(0, len(initial), PIECE):
            self._channel.send(
                {
                    "type": "data",
                    "machine": machine,
                    "id": conn_id,
                    "from_opener": True,
                    "data": initial[offset : offset + PIECE],
                }
            )
        self._forward(key, sock)

    def _dial(self, machine, conn_id, port):
        key = (machine, conn_id, False)
        try:
            sock = socket.create_connection(("127.0.0.1", port))
        except OSError:
            self._channel.send(
                {"type": "close", "machine": machine, "id": conn_id, "from_opener": False}
            )
            return
        with self._lock:
            self._connections[key] = Connection(sock)
        threading.Thread(target=self._forward, args=(key, sock), daemon=True).start()

    def _forward(self, key, sock):
        machine, conn_id, from_opener = key
        try:
            while data := sock.recv(PIECE):
                self._channel.send(
                    {
                        "type": "data",
                        "machine": machine,
                        "id": conn_id,
                        "from_opener": from_opener,
                        "data": data,
                    }
                )
        except OSError:
            pass
        self._channel.send(
            {"type": "close", "machine": machine, "id": conn_id, "from_opener": from_opener}
        )
        self._finish(key)

    def _route(self):
        while True:
            message = self._channel.receive()
            kind = message["type"]
            machine = message["machine"]
            conn_id = message["id"]
            if kind == "open":
                self._dial(machine, conn_id, message["port"])
                continue
            key = (machine, conn_id, not message.get("from_opener", False))
            with self._lock:
                connection = self._connections.get(key)
            if connection is None:
                continue
            try:
                if kind == "data":
                    connection.sock.sendall(message["data"])
                else:
                    connection.sock.shutdown(socket.SHUT_WR)
            except OSError:
                pass
            if kind == "close":
                self._finish(key)

    def _finish(self, key):
        with self._lock:
            connection = self._connections[key]
            connection.open_sides -= 1
            if connection.open_sides:
                return
            del self._connections[key]
        connection.sock.close()


class Connection:
    def __init__(self, sock):
        self.sock = sock
        self.open_sides = 2


if __name__ == "__main__":
    main()
