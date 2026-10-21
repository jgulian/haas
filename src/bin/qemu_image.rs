use std::{net::Ipv4Addr, path::PathBuf};

use anyhow::Result;
use clap::{Parser, Subcommand};
use haas::workspace::{
    capabilities::{CapabilityProvider, NetworkManager},
    qemu::{Accelerator, Base, Recipe, VmImageCache},
};

#[derive(Parser)]
#[command(
    name = "qemu-image",
    version,
    about = "Build guest images into an image root ahead of use, or prune stale ones"
)]
struct Options {
    /// The image root, as the workspace service's `--workspace-image-root`.
    #[arg(long, value_name = "DIRECTORY")]
    root: PathBuf,
    #[command(subcommand)]
    command: Operation,
}

#[derive(Subcommand)]
enum Operation {
    /// Build a built-in image unless the root already has it, and print its directory.
    Build {
        /// The image to build; without it, the one a workspace boots by default.
        #[arg(value_enum, default_value_t = Base::default())]
        base: Base,
        /// How QEMU runs the VM that bakes the image: `kvm`, or `tcg` where KVM isn't available.
        #[arg(long, value_enum, default_value_t = Accelerator::Kvm)]
        accelerator: Accelerator,
    },
    /// Remove images no longer current, unused downloads and interrupted builds.
    Prune,
}

#[tokio::main]
async fn main() -> Result<()> {
    let options = Options::parse();
    let images = VmImageCache::new(&options.root);
    match options.command {
        Operation::Build { base, accelerator } => {
            let image = images
                .ensure(
                    &Recipe::from(base),
                    &CapabilityProvider {
                        network: NetworkManager::new((Ipv4Addr::LOCALHOST, 0).into()).await?,
                    },
                    accelerator,
                )
                .await?;
            println!(
                "{}",
                image
                    .disk
                    .parent()
                    .expect("an image disk is in its directory")
                    .display()
            );
        }
        Operation::Prune => {
            for path in images.prune().await? {
                println!("removed {}", path.display());
            }
        }
    }

    Ok(())
}
