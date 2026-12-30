"""A guest that saves exactly what arrives after the checkpoint, through TCP EOF."""

import socket

with socket.create_server(("127.0.0.1", 0)) as listener:
    client = socket.create_connection(listener.getsockname())
    server, _ = listener.accept()

with client, server, client.makefile("rb") as reader:
    server.sendall(b"start")
    assert reader.read(5) == b"start"
    print("ready", flush=True)
    server.sendall(input().encode())
    server.shutdown(socket.SHUT_WR)
    with open("/data", "wb") as output:
        output.write(reader.read())
    print("done", flush=True)
    input()
