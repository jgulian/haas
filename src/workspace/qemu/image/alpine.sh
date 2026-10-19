# Sourced by every bake on Alpine.

install() {
    apk add --no-cache "$@"
}

# The base image: the packages, the guest agent started at boot and now, so the build can check
# it, and a one-second boot menu instead of the cloud image's ten; zero would wait forever.
base() {
    install "$@"
    rc-update add qemu-guest-agent default
    rc-service qemu-guest-agent start
    sed -i 's/^timeout=.*/timeout=1/' /etc/update-extlinux.conf
    update-extlinux
}
