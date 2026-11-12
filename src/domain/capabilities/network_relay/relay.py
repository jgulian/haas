import itertools
import socket
import threading

ADDRESS = ("127.0.0.1", 8080)
PIECE = 512 * 1024

# Bound when `channel.py` loads this module, so the relay is listening once the guest's programs
# are loaded.
LISTENER = socket.create_server(ADDRESS)


def run(channel):
    Relay(LISTENER, channel).serve()


class Relay:
    def __init__(self, listener, channel):
        self._listener = listener
        self._channel = channel
        self._lock = threading.Lock()
        self._connections = {}

    def serve(self):
        threading.Thread(target=self._route, daemon=True).start()
        for number in itertools.count(0, 2):
            sock, _ = self._listener.accept()
            self._channel.send({"type": "open", "id": number})
            self._start(number, sock)

    def _start(self, number, sock):
        with self._lock:
            self._connections[number] = Connection(sock)
        threading.Thread(target=self._forward, args=(number, sock), daemon=True).start()

    def _dial(self, number, port):
        try:
            sock = socket.create_connection(("127.0.0.1", port))
        except OSError:
            self._channel.send({"type": "close", "id": number})
            return
        self._start(number, sock)

    def _forward(self, number, sock):
        try:
            while data := sock.recv(PIECE):
                self._channel.send({"type": "data", "id": number, "data": data})
        except OSError:
            pass
        self._channel.send({"type": "close", "id": number})
        self._finish(number)

    def _route(self):
        while True:
            message = self._channel.receive()
            kind = message["type"]
            number = message["id"]
            if kind == "open":
                self._dial(number, message["port"])
                continue
            with self._lock:
                connection = self._connections.get(number)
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
                self._finish(number)

    def _finish(self, number):
        with self._lock:
            connection = self._connections[number]
            connection.open_sides -= 1
            if connection.open_sides:
                return
            del self._connections[number]
        connection.sock.close()


class Connection:
    def __init__(self, sock):
        self.sock = sock
        self.open_sides = 2
