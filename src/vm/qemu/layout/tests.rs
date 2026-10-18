use super::*;

fn names(path: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(path)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

#[tokio::test]
async fn disk_numbers_exceed_every_existing_position_of_any_token() -> Result<()> {
    let root = tempfile::tempdir()?;
    let disks = DiskFiles::of(root.path());
    std::fs::create_dir(disks.path())?;
    assert_eq!(disks.next_number().await?, 1);

    for name in [
        "os-4-3.qcow2",
        "workspace-12-7.raw",
        "workspace-4-2.qcow2",
        "notes",
    ] {
        std::fs::write(disks.file(name), b"")?;
    }
    assert_eq!(disks.next_number().await?, 8);
    assert_eq!(DiskFiles::os(4, 8), "os-4-8.qcow2");
    assert_eq!(DiskFiles::flat_workspace(5, 1), "workspace-5-1.raw");
    assert_eq!(DiskFiles::workspace_overlay(5, 2), "workspace-5-2.qcow2");
    assert_eq!(disk_format("workspace-12-7.raw"), "raw");
    assert_eq!(disk_format("workspace-4-2.qcow2"), "qcow2");

    Ok(())
}

#[tokio::test]
async fn only_disk_files_the_live_chains_do_not_name_are_removed() -> Result<()> {
    let root = tempfile::tempdir()?;
    let disks = DiskFiles::of(root.path());
    std::fs::create_dir(disks.path())?;
    std::fs::create_dir(disks.file(".workspace-staging"))?;
    for name in [
        "os-1-1.qcow2",
        "os-1-2.qcow2",
        "os-2-3.qcow2",
        "workspace-1-1.raw",
        "workspace-1-2.qcow2",
        "workspace-2-3.qcow2",
    ] {
        std::fs::write(disks.file(name), b"")?;
    }
    let live = DiskChains {
        os: vec!["os-1-1.qcow2".into(), "os-2-3.qcow2".into()],
        workspace: vec!["workspace-1-1.raw".into(), "workspace-2-3.qcow2".into()],
    };

    remove_unreferenced_disks(root.path(), &live).await?;
    assert_eq!(
        names(disks.path()),
        [
            ".workspace-staging",
            "os-1-1.qcow2",
            "os-2-3.qcow2",
            "workspace-1-1.raw",
            "workspace-2-3.qcow2",
        ]
    );
    assert_eq!(
        live.relative().collect::<Vec<_>>(),
        [
            "disks/os-1-1.qcow2",
            "disks/os-2-3.qcow2",
            "disks/workspace-1-1.raw",
            "disks/workspace-2-3.qcow2",
        ]
    );

    Ok(())
}

#[tokio::test]
async fn image_files_are_named_relative_to_the_vm_directory() -> Result<()> {
    let root = tempfile::tempdir()?;
    let image = ImageFiles::of(root.path());
    std::fs::create_dir(image.path())?;
    std::fs::write(image.seed(), b"")?;
    std::fs::write(image.identity(), b"")?;

    assert_eq!(
        image.relative().await?,
        ["image/id_ed25519", "image/seed.img"]
    );

    Ok(())
}

#[test]
fn a_new_process_logs_above_every_earlier_one() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let logs = Logs::of(directory.path());
    assert_eq!(logs.next_number()?, 1);
    std::fs::write(logs.qemu(1), "")?;
    std::fs::write(logs.serial(3), "")?;

    assert_eq!(logs.next_number()?, 4);

    Ok(())
}
