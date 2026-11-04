import base64
import itertools
import os
import socket
import threading

from channel import Channel

ADDRESS = ("127.0.0.1", 8080)
PIECE = 512 * 1024


def main():
    listener = socket.create_server(ADDRESS)
    if os.fork():
        os._exit(0)
    os.setsid()
    Relay(listener).serve()


class Relay:
    def __init__(self, listener):
        self._listener = listener
        self._channel = Channel.connect("network")
        self._lock = threading.Lock()
        self._connections = {}

    def serve(self):
        threading.Thread(target=self._route, daemon=True).start()
        for number in itertools.count(0, 2):
            sock, _ = self._listener.accept()
            self._channel.send({"open": {"id": number}})
            self._start(number, sock)

    def _start(self, number, sock):
        with self._lock:
            self._connections[number] = Connection(sock)
        threading.Thread(target=self._forward, args=(number, sock), daemon=True).start()

    def _dial(self, number, port):
        try:
            sock = socket.create_connection(("127.0.0.1", port))
        except OSError:
            self._channel.send({"close": {"id": number}})
            return
        self._start(number, sock)

    def _forward(self, number, sock):
        try:
            while data := sock.recv(PIECE):
                self._channel.send({"data": {"id": number, "data": base64.b64encode(data).decode()}})
        except OSError:
            pass
        self._channel.send({"close": {"id": number}})
        self._finish(number)

    def _route(self):
        while True:
            ((kind, part),) = self._channel.receive().items()
            if kind == "open":
                self._dial(part["id"], part["port"])
                continue
            with self._lock:
                connection = self._connections.get(part["id"])
            if connection is None:
                continue
            try:
                if kind == "data":
                    connection.sock.sendall(base64.b64decode(part["data"]))
                else:
                    connection.sock.shutdown(socket.SHUT_WR)
            except OSError:
                pass
            if kind == "close":
                self._finish(part["id"])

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


main()
