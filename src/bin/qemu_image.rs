use anyhow::{Result, ensure};
use haas::workspace::qemu::image;

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.is_empty() || args[0] == "--help" {
        println!(
            "Usage: cargo run --bin qemu-image -- NEW_DIRECTORY\nBuild Alpine qcow2, metadata.json, cloud-init seed, and SSH key. Parent directory must exist."
        );
        return Ok(());
    }

    ensure!(args.len() == 1, "expected one output directory");
    eprintln!(
        "Preparing Alpine image in {}",
        std::path::Path::new(&args[0]).display()
    );

    let image = image::alpine(&args[0]).await?;
    println!(
        "disk: {}\nseed: {}\nSSH key: {}",
        image.disk.display(),
        image.seed.display(),
        image.identity_file.display()
    );

    Ok(())
}
