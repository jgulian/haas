from .server import Server

server = Server(("0.0.0.0", 8000))
print("Mock LLM ready", flush=True)
server.serve_forever()
