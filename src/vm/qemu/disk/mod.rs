//! Host-side disk files; nothing here touches a running VM.
mod chain;
mod debugfs;
mod offline;
mod qemu_img;
mod workspace;

pub(super) use chain::{flatten, overlays};
pub(super) use offline::QemuOfflineDisk;
pub(super) use qemu_img::{convert, resize};
pub(super) use workspace::create as create_workspace;
