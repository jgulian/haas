use std::time::Duration;

use anyhow::{Context, Result, ensure};
use tokio::process::Command;

use crate::workspace::{manager::WorkspaceMetadata, qemu::image::ImageMetadata, vm::Vm};

/// Cloud-init can still be installing Git when SSH first accepts connections.
pub(super) async fn wait_for_git(vm: &impl Vm, duration: Duration) -> Result<()> {
    tokio::time::timeout(duration, async {
        loop {
            if vm.exec("command -v git").await?.success() {
                return Ok::<_, anyhow::Error>(());
            }

            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    })
    .await
    .context("Guest Git provisioning timed out; install Git in the image")?
}

pub(super) async fn read(vm: &impl Vm, image: &ImageMetadata) -> Result<WorkspaceMetadata> {
    let git = vm
        .exec("LC_ALL=C git -C /workspace rev-parse --show-toplevel")
        .await?;
    let is_git_repo = git.success();
    ensure!(
        is_git_repo || (git.exit_code == 128 && git.stderr.contains("not a git repository")),
        "Inspect workspace Git root: {}",
        git.stderr
    );
    let worktree = if is_git_repo {
        git.stdout
            .strip_suffix('\n')
            .unwrap_or(&git.stdout)
            .to_owned()
    } else {
        "/workspace".into()
    };

    // Prompt date follows the host's current UTC clock, not the guest's virtual clock.
    let date = Command::new("date")
        .args(["-u", "+%Y-%m-%d"])
        .kill_on_drop(true)
        .output()
        .await?;
    ensure!(
        date.status.success(),
        "Read host date: {}",
        String::from_utf8_lossy(&date.stderr)
    );

    Ok(WorkspaceMetadata {
        directory: "/workspace".into(),
        worktree,
        is_git_repo,
        platform: image.platform.clone(),
        date: String::from_utf8(date.stdout)?.trim().to_owned(),
    })
}
