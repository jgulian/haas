use anyhow::{Result, ensure};
use tokio::process::Command;

use crate::{
    vm::{GUEST_WORKSPACE, ImageMetadata, Vm},
    workspace::manager::WorkspaceMetadata,
};

/// Cloud-init can still be installing Git when SSH first accepts connections.
pub(super) async fn wait_for_git(vm: &impl Vm) -> Result<()> {
    loop {
        if vm.exec("command -v git").await?.success() {
            return Ok(());
        }

        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
}

pub(super) async fn read(vm: &impl Vm, image: &ImageMetadata) -> Result<WorkspaceMetadata> {
    let git = vm
        .exec(&format!(
            "LC_ALL=C git -C {GUEST_WORKSPACE} rev-parse --show-toplevel"
        ))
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
        GUEST_WORKSPACE.into()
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
        directory: GUEST_WORKSPACE.into(),
        worktree,
        is_git_repo,
        platform: image.platform.clone(),
        date: String::from_utf8(date.stdout)?.trim().to_owned(),
    })
}
