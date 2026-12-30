//! The worker's end of a guest's network card.
//!
//! The card is a virtio-net device on a TAP, [`TAP`], in a network namespace
//! of the guest's own, which holds nothing else: no addresses, routes or
//! forwarding. The worker reads and writes the card's frames on a packet
//! socket bound to the TAP, and is the only thing on the guest's link that
//! answers it.
//!
//! A guest without a hypervisor has a network stack of the host's kernel
//! instead. Its card is a TAP in its own namespace, whose file the worker holds
//! ([`GuestNetwork::open_in`]).

mod frame;

use std::ffi::CStr;
use std::future::pending;
use std::io;
use std::mem::{size_of, size_of_val};
use std::os::fd::{AsFd, AsRawFd, FromRawFd, OwnedFd};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use rustix::fs::{Mode, OFlags, open};
use rustix::io::Errno;
use rustix::ioctl::{IntegerSetter, Opcode, Setter, ioctl};
use rustix::net::{AddressFamily, RecvFlags, SendFlags, SocketType, recv, send, socket};
use rustix::thread::{LinkNameSpaceType, UnshareFlags, move_into_link_name_space, unshare_unsafe};
use tokio::io::Interest;
use tokio::io::unix::AsyncFd;
use tokio::process::Command;
use tokio::sync::oneshot;

use self::frame::{Frame, LARGEST_FRAME};

/// The TAP the hypervisor puts the guest's network card on, by name.
pub const TAP: &str = "tap0";

/// [`TAP`] for the calls that take a C string.
const TAP_C: &CStr = c"tap0";

/// The card of a guest without a hypervisor, by the name it has in the guest.
const GUEST_TAP: &str = "eth0";

/// The MAC address of the guest's network card. Each guest is alone on its
/// link, so they all have the same one.
pub const GUEST_MAC: &str = "02:00:00:00:00:01";

/// The bytes the packet socket buffers in each direction, which has room for
/// bursts of the large frames a guest leaves the card to segment.
const SOCKET_BUFFER: libc::c_int = 4 * 1024 * 1024;

/// From linux/if_tun.h.
const TUNSETIFF: Opcode = 0x4004_54ca;
const TUNSETPERSIST: Opcode = 0x4004_54cb;
const SIOCSIFHWADDR: Opcode = 0x8924;
const IFF_TAP: u16 = 0x0002;
const IFF_NO_PI: u16 = 0x1000;
const IFF_MULTI_QUEUE: u16 = 0x0100;
const IFF_VNET_HDR: u16 = 0x4000;

/// From linux/rtnetlink.h and linux/if_link.h.
const RTM_SETLINK: u16 = 19;
const NLM_F_REQUEST: u16 = 0x1;
const NLM_F_ACK: u16 = 0x4;
const IFLA_IFNAME: u16 = 3;
const IFLA_AF_SPEC: u16 = 26;
const IFLA_INET6_ADDR_GEN_MODE: u16 = 8;
const IN6_ADDR_GEN_MODE_NONE: u8 = 1;

/// A guest's network card's worker end: the namespace its TAP is in, where the
/// hypervisor runs ([`GuestNetwork::start_inside`]), and a packet socket bound
/// to the TAP, or the TAP's own file for a guest without a hypervisor.
///
/// The guest sends IPv4 packets and ARP requests. Every address it asks for is
/// answered with one MAC address, so it needs no gateway on its link. Packets
/// are read whole, no larger than the card's MTU, with their checksums, even
/// when the guest leaves those to its card.
///
/// Nothing of it is saved: a restored guest is given a new one with the same
/// names and MAC addresses, and packets at the card at a checkpoint are
/// dropped. The namespace goes once this and the hypervisor are gone.
pub struct GuestNetwork {
    namespace: OwnedFd,
    socket: AsyncFd<OwnedFd>,
    connected: AtomicBool,
}

impl GuestNetwork {
    /// A new namespace with its TAP up and the packet socket bound to it.
    /// Making it takes `CAP_SYS_ADMIN`, `CAP_NET_ADMIN`, `CAP_NET_RAW` and
    /// `/dev/net/tun`.
    pub async fn create() -> GuestNetwork {
        let (made, making) = oneshot::channel();
        // Only the thread that unshares moves into the namespace, so it's one
        // of its own, which ends once it has made it.
        thread::spawn(move || {
            let _ = made.send(make_namespace());
        });
        let (namespace, socket) = making
            .await
            .expect("Making a guest's network namespace doesn't panic");

        GuestNetwork::new(namespace, socket, true)
    }

    /// The worker's end of the card of a guest without a hypervisor, whose
    /// network namespace is `namespace`. The card is made if the guest has
    /// none, as at boot, and stays when this is gone. It starts disconnected
    /// ([`GuestNetwork::connect`]). The guest is given no offloads, so its
    /// kernel segments and checksums what it sends.
    pub async fn open_in(namespace: OwnedFd) -> GuestNetwork {
        let (opened, opening) = oneshot::channel();
        thread::spawn(move || {
            move_into_link_name_space(namespace.as_fd(), Some(LinkNameSpaceType::Network))
                .expect("The worker may enter a guest's network namespace");
            let _ = opened.send((open_guest_tap(), namespace));
        });
        let (tap, namespace) = opening.await.expect("Opening a guest's card doesn't panic");

        GuestNetwork::new(namespace, tap, false)
    }

    fn new(namespace: OwnedFd, socket: OwnedFd, connected: bool) -> GuestNetwork {
        GuestNetwork {
            namespace,
            socket: AsyncFd::new(socket).expect("A card's file can be waited on"),
            connected: AtomicBool::new(connected),
        }
    }

    /// Lets packets cross between the guest and the worker.
    pub fn connect(&self) {
        self.connected.store(true, Ordering::Release);
    }

    /// Drops what's sent either way from now on, so the guest's kernel, which
    /// runs even while the guest doesn't, takes nothing and isn't heard.
    pub fn disconnect(&self) {
        self.connected.store(false, Ordering::Release);
    }

    /// Has `command` start inside the namespace.
    pub fn start_inside(&self, command: &mut Command) {
        let namespace = self
            .namespace
            .try_clone()
            .expect("A namespace's file can be duplicated");
        // SAFETY: between fork and exec the child only calls setns, which is
        // async-signal-safe.
        unsafe {
            command.pre_exec(move || {
                move_into_link_name_space(namespace.as_fd(), Some(LinkNameSpaceType::Network))?;

                Ok(())
            });
        }
    }

    /// The next IPv4 packets the guest sends on its card, once there are any,
    /// answering its ARP requests meanwhile. One frame from the card can hold
    /// several. It loses nothing when cancelled.
    pub async fn read(&self) -> Vec<Vec<u8>> {
        loop {
            let mut frame = vec![0; LARGEST_FRAME];
            let read = self
                .socket
                .async_io(Interest::READABLE, |socket| {
                    // A frame past the end of the buffer is cut short, and so
                    // doesn't make sense.
                    match rustix::io::read(socket, &mut frame[..]) {
                        Err(Errno::AGAIN) => Err(io::ErrorKind::WouldBlock.into()),
                        read => Ok(read),
                    }
                })
                .await
                .expect("A card's file can be waited on");
            let length = match read {
                Ok(length) => length,
                // The kernel can't describe the offload the guest asked for,
                // and has dropped the frame.
                Err(Errno::INVAL) => continue,
                // The guest deleted its card.
                Err(Errno::BADFD) => return pending().await,
                Err(error) => panic!("A card's file can be read: {error}"),
            };
            if !self.connected.load(Ordering::Acquire) {
                continue;
            }
            match frame::read(&mut frame[..length]) {
                Frame::Packets(packets) if !packets.is_empty() => return packets,
                Frame::Packets(_) => {}
                Frame::ArpReply(reply) => self.send(&reply),
            }
        }
    }

    /// Sends `packet`, an IPv4 packet no larger than the card's MTU, to the
    /// guest.
    pub fn write(&self, packet: &[u8]) {
        self.send(&frame::to_guest(packet));
    }

    /// Sends `frame` on the TAP. It's dropped when the card has no room for
    /// it, is down or gone, or is disconnected, as a network drops it.
    fn send(&self, frame: &[u8]) {
        if !self.connected.load(Ordering::Acquire) {
            return;
        }
        match rustix::io::write(self.socket.get_ref(), frame) {
            Ok(_) | Err(Errno::AGAIN | Errno::NOBUFS | Errno::NOMEM | Errno::IO | Errno::BADFD) => {
            }
            Err(error) => panic!("A frame can be sent on a guest's TAP: {error}"),
        }
    }
}

/// Moves the calling thread into a new network namespace with a TAP that's up,
/// and gives the namespace and a packet socket bound to the TAP.
fn make_namespace() -> (OwnedFd, OwnedFd) {
    // SAFETY: the thread shares no network state with the worker's others,
    // and ends once it has made the namespace.
    unsafe { unshare_unsafe(UnshareFlags::NEWNET) }
        .expect("The worker may make a network namespace");
    let namespace = open(
        "/proc/thread-self/ns/net",
        OFlags::RDONLY | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .expect("A thread's network namespace opens");
    make_tap();
    // NETLINK_ROUTE is protocol 0.
    let netlink =
        socket(AddressFamily::NETLINK, SocketType::RAW, None).expect("A netlink socket opens");
    turn_off_ipv6_addresses(&netlink);
    let up = libc::IFF_UP as u32;
    set_link(&netlink, up, &[]).expect("The worker may bring its TAP up");

    (namespace, packet_socket())
}

/// Opens [`GUEST_TAP`] in the calling thread's namespace, making it first if
/// there's none, with [`GUEST_MAC`]. It has more than one queue so that what
/// saves the guest can open it too.
fn open_guest_tap() -> OwnedFd {
    let tap = open_tap(
        GUEST_TAP,
        IFF_TAP | IFF_NO_PI | IFF_VNET_HDR | IFF_MULTI_QUEUE,
    );
    // SAFETY: an ifreq of zeros is valid.
    let mut request: libc::ifreq = unsafe { std::mem::zeroed() };
    // SAFETY: a sockaddr of zeros is valid.
    let mut address: libc::sockaddr = unsafe { std::mem::zeroed() };
    address.sa_family = libc::ARPHRD_ETHER;
    for (byte, mac) in address.sa_data.iter_mut().zip(frame::GUEST_MAC.0) {
        *byte = mac as libc::c_char;
    }
    request.ifr_ifru.ifru_hwaddr = address;
    // SAFETY: SIOCSIFHWADDR takes an ifreq.
    unsafe { ioctl(&tap, Setter::<SIOCSIFHWADDR, libc::ifreq>::new(request)) }
        .expect("The worker may set a TAP's MAC address");
    rustix::io::ioctl_fionbio(&tap, true).expect("A TAP can be made not to block");

    tap
}

/// An ifreq naming a TAP to make.
#[repr(C)]
struct InterfaceRequest {
    name: [u8; 16],
    flags: u16,
    padding: [u8; 22],
}

/// Makes [`TAP`] in the calling thread's namespace, which stays once its file
/// is closed, for the hypervisor to open.
fn make_tap() {
    open_tap(TAP, IFF_TAP | IFF_NO_PI);
}

/// Opens the TAP `name` with `flags` in the calling thread's namespace, where
/// it stays once the file given is closed.
fn open_tap(name: &str, flags: u16) -> OwnedFd {
    let tap = open(
        "/dev/net/tun",
        OFlags::RDWR | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .expect("The worker may open /dev/net/tun");
    let mut request = InterfaceRequest {
        name: [0; 16],
        flags,
        padding: [0; 22],
    };
    request.name[..name.len()].copy_from_slice(name.as_bytes());
    // SAFETY: TUNSETIFF takes an ifreq, which InterfaceRequest lays out.
    unsafe { ioctl(&tap, Setter::<TUNSETIFF, InterfaceRequest>::new(request)) }
        .expect("The worker may make a TAP");
    // SAFETY: TUNSETPERSIST takes an integer.
    unsafe { ioctl(&tap, IntegerSetter::<TUNSETPERSIST>::new_usize(1)) }
        .expect("The worker may keep a TAP");

    tap
}

/// Keeps the kernel from giving [`TAP`] an IPv6 address, so it sends the guest
/// nothing of its own.
fn turn_off_ipv6_addresses(netlink: &OwnedFd) {
    let mode = attribute(IFLA_INET6_ADDR_GEN_MODE, &[IN6_ADDR_GEN_MODE_NONE]);
    let family = attribute(libc::AF_INET6 as u16, &mode);
    match set_link(netlink, 0, &attribute(IFLA_AF_SPEC, &family)) {
        // A kernel without IPv6 has none to turn off.
        Ok(()) | Err(Errno::AFNOSUPPORT) => {}
        Err(error) => panic!("The worker may set its TAP's IPv6 addressing: {error}"),
    }
}

/// Sets `flags` on [`TAP`], and what `attributes` says, with rtnetlink.
fn set_link(netlink: &OwnedFd, flags: u32, attributes: &[u8]) -> Result<(), Errno> {
    // An ifinfomsg for any family and no index, with the flags to change.
    let mut body = vec![0; 8];
    body.extend(flags.to_ne_bytes());
    body.extend(flags.to_ne_bytes());
    body.extend(attribute(IFLA_IFNAME, TAP_C.to_bytes_with_nul()));
    body.extend(attributes);
    let length = u32::try_from(16 + body.len()).expect("A request fits a netlink message");
    let mut request = length.to_ne_bytes().to_vec();
    request.extend(RTM_SETLINK.to_ne_bytes());
    request.extend((NLM_F_REQUEST | NLM_F_ACK).to_ne_bytes());
    request.extend([0; 8]);
    request.extend(body);
    send(netlink, &request, SendFlags::empty()).expect("netlink takes a request");

    let mut answer = [0; 1024];
    recv(netlink, &mut answer[..], RecvFlags::empty()).expect("netlink answers a request");
    let error = i32::from_ne_bytes(answer[16..20].try_into().expect("An answer has an error"));

    match error {
        0 => Ok(()),
        error => Err(Errno::from_raw_os_error(-error)),
    }
}

/// A netlink attribute of `kind` holding `payload`, padded to 4 bytes.
fn attribute(kind: u16, payload: &[u8]) -> Vec<u8> {
    let length = 4 + payload.len();
    let mut attribute = u16::try_from(length)
        .expect("An attribute fits its length")
        .to_ne_bytes()
        .to_vec();
    attribute.extend(kind.to_ne_bytes());
    attribute.extend(payload);
    attribute.resize(length.next_multiple_of(4), 0);

    attribute
}

/// A packet socket bound to [`TAP`] in the calling thread's namespace. It reads
/// the frames the guest sends, not those sent to it, and each frame it reads or
/// writes follows a virtio-net header that says what of it is offloaded.
fn packet_socket() -> OwnedFd {
    // With no protocol, it receives nothing before it's bound.
    // SAFETY: socket takes no pointers.
    let fd = unsafe { libc::socket(libc::AF_PACKET, libc::SOCK_RAW | libc::SOCK_CLOEXEC, 0) };
    assert!(
        fd >= 0,
        "The worker may open a packet socket: {}",
        io::Error::last_os_error()
    );
    // SAFETY: the socket was just opened, and nothing else owns it.
    let socket = unsafe { OwnedFd::from_raw_fd(fd) };
    set_option(&socket, libc::SOL_PACKET, libc::PACKET_VNET_HDR, 1);
    set_option(&socket, libc::SOL_PACKET, libc::PACKET_IGNORE_OUTGOING, 1);
    for buffer in [libc::SO_RCVBUFFORCE, libc::SO_SNDBUFFORCE] {
        set_option(&socket, libc::SOL_SOCKET, buffer, SOCKET_BUFFER);
    }

    // SAFETY: a sockaddr_ll of zeros is valid.
    let mut address: libc::sockaddr_ll = unsafe { std::mem::zeroed() };
    address.sll_family = libc::AF_PACKET as u16;
    address.sll_protocol = (libc::ETH_P_ALL as u16).to_be();
    // SAFETY: the name is a C string.
    let index = unsafe { libc::if_nametoindex(TAP_C.as_ptr()) };
    address.sll_ifindex = libc::c_int::try_from(index).expect("An interface's index is an int");
    // SAFETY: the address is a sockaddr_ll of the length given.
    let bound = unsafe {
        libc::bind(
            socket.as_raw_fd(),
            (&raw const address).cast(),
            size_of_val(&address) as libc::socklen_t,
        )
    };
    assert_eq!(
        bound,
        0,
        "A packet socket binds to the TAP: {}",
        io::Error::last_os_error()
    );
    rustix::io::ioctl_fionbio(&socket, true).expect("A socket can be made not to block");

    socket
}

/// Sets `socket`'s integer option `name` at `level` to `value`.
fn set_option(socket: &OwnedFd, level: libc::c_int, name: libc::c_int, value: libc::c_int) {
    // SAFETY: the option's value is an int of the length given.
    let set = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            level,
            name,
            (&raw const value).cast(),
            size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    assert_eq!(
        set,
        0,
        "The worker may set a packet socket's option {name}: {}",
        io::Error::last_os_error()
    );
}
