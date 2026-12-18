//! The HTTP API in front of haas's services.

mod router;

use std::path::PathBuf;

use clap::Args;

use instance_config::{VmConfig, VmRequest};
pub use router::router;

/// Image directories on the workers, selected by the administrator of the API.
#[derive(Args, Clone)]
pub struct VmImages {
    /// The image to use for new QEMU instances.
    #[arg(
        long,
        env = "HAAS_QEMU_IMAGE",
        default_value = "/var/lib/haas/images/alpine"
    )]
    qemu_image: PathBuf,
    /// The image to use for new Firecracker instances.
    #[arg(
        long,
        env = "HAAS_FIRECRACKER_IMAGE",
        default_value = "/var/lib/haas/images/alpine"
    )]
    firecracker_image: PathBuf,
}

impl VmImages {
    /// Fixes the image in the stored configuration when the instance is added.
    fn configure(self, request: VmRequest) -> VmConfig {
        match request {
            VmRequest::Qemu { resources, upload } => VmConfig::Qemu {
                image: self.qemu_image,
                resources,
                upload,
            },
            VmRequest::Firecracker { resources, upload } => VmConfig::Firecracker {
                image: self.firecracker_image,
                resources,
                upload,
            },
        }
    }
}
