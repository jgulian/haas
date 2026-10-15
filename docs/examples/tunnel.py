"""Tunneling connections into and out of a workspace

A workspace's tunnel carries connections both ways between its guest and the machine holding the
tunnel, through the API.

Egress is out of the VM: the guest connects to one of the workspace's routes, an address fixed
when the workspace is created, and the connection comes out on this machine, which dials the
address the route maps to here, or answers it with a handler. Routes skip the workspace's allow
and deny lists, and a connection to a route is reset while no tunnel is held.

Ingress is into the VM: this machine connects to a port on the guest, with `connect` for a
single connection or `forwards` for a local port whose every connection is carried to the guest.

`async with workspace.tunnel(...)` holds the tunnel for a block; a program that only hosts a
tunnel awaits `workspace.tunnel(...).hold()` instead, which holds it until cancelled.
"""

import asyncio

import haas
from haas.openai import OpenAIModel

MODEL = OpenAIModel("gpt-5", base_url="https://api.openai.com/v1")

# Egress: the guest connects to this address, and the tunnel carries the connection out of the VM
# to a service on this machine.
EGRESS = "10.0.0.5:8000"
EGRESS_TARGET = "127.0.0.1:8000"

# Ingress: this machine connects to this port on the guest, and the tunnel carries the
# connection into the VM.
INGRESS = 3000


async def read_guest_port(tunnel: haas.Tunnel, port: int) -> bytes:
    """Sends an HTTP request to `port` on the guest, and returns the whole response."""
    stream = await tunnel.connect(port)
    await stream.write(b"GET / HTTP/1.0\r\n\r\n")
    await stream.finish()
    response = b""
    while data := await stream.read():
        response += data
    await stream.close()
    return response


async def main() -> None:
    async with haas.Haas() as client:
        workspace = await client.create_workspace(
            network=haas.NetworkConfig(routes=[EGRESS]),
        )
        async with (
            # `forwards` also makes localhost:8080 here reach the guest's INGRESS port.
            workspace.tunnel(
                routes={EGRESS: EGRESS_TARGET}, forwards={8080: INGRESS}
            ) as tunnel,
            client.responder([workspace], model=MODEL),
        ):
            thread = await workspace.create_thread(model=MODEL.name)
            result = await thread.run(
                "Report what `curl -s http://10.0.0.5:8000/` returns. Then run "
                "`python3 -m http.server 3000 &`."
            )
            print(f"egress: {result.text}")
            print(f"ingress: {(await read_guest_port(tunnel, INGRESS)).decode()}")

        await workspace.delete()


asyncio.run(main())
