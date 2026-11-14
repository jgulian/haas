use std::path::{Path, PathBuf};

use serde_json::{Value, json};

const BOOT_ARGS: &str = "console=ttyS0 reboot=k panic=1";

pub(super) struct Image {
    kernel: PathBuf,
    pub(super) rootfs: PathBuf,
}

impl Image {
    pub(super) fn open(directory: &Path) -> Image {
        Image {
            kernel: directory.join("vmlinux"),
            rootfs: directory.join("rootfs.ext4"),
        }
    }

    pub(super) fn config(&self, disk: &Path) -> Value {
        json!({
            "boot-source": {
                "kernel_image_path": self.kernel,
                "boot_args": BOOT_ARGS,
            },
            "drives": [{
                "drive_id": "rootfs",
                "path_on_host": disk,
                "is_root_device": true,
                "is_read_only": false,
            }],
        })
    }
}
