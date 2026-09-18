use std::path::PathBuf;

use anyhow::Result;
use clap::Parser;
use haas::workspace::qemu::image;

#[derive(Parser)]
#[command(
    name = "qemu-image",
    version,
    about = "Build Alpine qcow2, metadata, cloud-init seed, and SSH key"
)]
struct Options {
    /// New output directory; its parent must exist.
    #[arg(value_name = "NEW_DIRECTORY")]
    output: PathBuf,
}

#[tokio::main]
async fn main() -> Result<()> {
    let options = Options::parse();
    eprintln!("Preparing Alpine image in {}", options.output.display());

    let image = image::alpine(&options.output).await?;
    println!(
        "disk: {}\nseed: {}\nSSH key: {}",
        image.disk.display(),
        image.seed.display(),
        image.identity_file.display()
    );

    Ok(())
}
