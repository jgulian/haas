# TODO: Carrying the interface over a channel isn't the right way to do it. It will be replaced by a
# virtio-net device on a host tap.
"""The guest's tun interface `haas0`: copies each packet the guest's kernel sends on it to the host
over the `interface` channel, and each packet the host sends on the channel back into it.

It returns once `haas0` exists, and carries on in the background. The host configures the
interface's addresses and routes.
"""

import fcntl
import os
import struct
import threading

from channel import Channel

NAME = b"haas0"
# From linux/if_tun.h.
TUNSETIFF = 0x400454CA
IFF_TUN = 0x0001
IFF_NO_PI = 0x1000
# The largest packet a tun interface carries.
MAX_PACKET = 65535


def main():
    loaded, loading = os.pipe()
    if os.fork():
        os.close(loading)
        os._exit(0 if os.read(loaded, 1) else 1)
    os.close(loaded)
    os.setsid()

    tun = os.open("/dev/net/tun", os.O_RDWR)
    fcntl.ioctl(tun, TUNSETIFF, struct.pack("16sH", NAME, IFF_TUN | IFF_NO_PI))
    channel = Channel("interface")
    os.write(loading, b"\n")
    os.close(loading)

    threading.Thread(target=_to_guest, args=(channel, tun), daemon=True).start()
    while True:
        channel.send(os.read(tun, MAX_PACKET))


def _to_guest(channel, tun):
    while True:
        packet = channel.receive()
        try:
            os.write(tun, packet)
        except OSError:
            # The kernel refuses a malformed packet, as a network would drop it.
            pass


if __name__ == "__main__":
    main()
