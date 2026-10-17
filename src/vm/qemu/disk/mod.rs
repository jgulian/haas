//! Host-side disk files; nothing here touches a running VM.
//!
//! A disk chain is a list of file names in `disks/`, base first. Every chain is
//! non-empty, and every file after the first is a qcow2 overlay backed by the one
//! before it.
mod chain;
mod debugfs;
mod offline;
mod qemu_img;
mod workspace;

pub(super) use chain::{flatten, overlays};
pub(crate) use offline::{Access, FreeSpace, Inode, InodeKind, OfflineDisk};
pub(super) use qemu_img::{convert, create_overlay, rebase, resize};
pub(super) use workspace::create as create_workspace;
