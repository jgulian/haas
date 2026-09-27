use super::*;
use crate::vm::CheckpointKind;

fn header(kind: CheckpointKind, generation: u64, os: &[&str], workspace: &[&str]) -> Vec<u8> {
    serde_json::to_vec(&SlotHeader {
        checkpoint: CheckpointHeader { kind, generation },
        disks: DiskChains {
            os: os.iter().map(|name| name.to_string()).collect(),
            workspace: workspace.iter().map(|name| name.to_string()).collect(),
        },
    })
    .unwrap()
}

fn names(path: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(path)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

#[tokio::test]
async fn disk_numbers_exceed_every_existing_position() -> Result<()> {
    let root = tempfile::tempdir()?;
    let directory = VmDirectory::new(root.path());
    let disks = DiskFiles::of(&directory);
    std::fs::create_dir(disks.path())?;
    assert_eq!(disks.next_number().await?, 1);

    for name in [
        "os-3.qcow2",
        "workspace-7.raw",
        "workspace-2.qcow2",
        "notes",
    ] {
        std::fs::write(disks.file(name), b"")?;
    }
    assert_eq!(disks.next_number().await?, 8);
    assert_eq!(disk_format("workspace-7.raw"), "raw");
    assert_eq!(disk_format("workspace-2.qcow2"), "qcow2");

    Ok(())
}

#[tokio::test]
async fn only_disk_files_no_slot_or_live_chain_names_are_removed() -> Result<()> {
    let root = tempfile::tempdir()?;
    let directory = VmDirectory::new(root.path());
    let disks = DiskFiles::of(&directory);
    std::fs::create_dir(disks.path())?;
    std::fs::create_dir(disks.file(".workspace-staging"))?;
    for name in [
        "os-1.qcow2",
        "os-2.qcow2",
        "os-3.qcow2",
        "os-4.qcow2",
        "workspace-1.raw",
        "workspace-2.qcow2",
        "workspace-3.qcow2",
    ] {
        std::fs::write(disks.file(name), b"")?;
    }
    let one = directory.slot(CheckpointSlot::One);
    std::fs::create_dir(one.path())?;
    std::fs::write(
        one.manifest(),
        header(
            CheckpointKind::Hibernate,
            1,
            &["os-1.qcow2"],
            &["workspace-1.raw"],
        ),
    )?;
    let two = directory.slot(CheckpointSlot::Two);
    std::fs::create_dir(two.path())?;
    std::fs::write(two.manifest(), b"not json")?;

    assert!(remove_unreferenced_disks(&directory, None).await.is_err());
    assert_eq!(names(disks.path()).len(), 8);

    std::fs::write(
        two.manifest(),
        header(
            CheckpointKind::Persist,
            2,
            &["os-1.qcow2", "os-2.qcow2"],
            &["workspace-1.raw", "workspace-2.qcow2"],
        ),
    )?;
    let live = DiskChains {
        os: vec![
            "os-1.qcow2".into(),
            "os-2.qcow2".into(),
            "os-3.qcow2".into(),
        ],
        workspace: vec!["workspace-1.raw".into(), "workspace-2.qcow2".into()],
    };
    remove_unreferenced_disks(&directory, Some(&live)).await?;
    assert_eq!(
        names(disks.path()),
        [
            ".workspace-staging",
            "os-1.qcow2",
            "os-2.qcow2",
            "os-3.qcow2",
            "workspace-1.raw",
            "workspace-2.qcow2",
        ]
    );

    std::fs::remove_dir_all(two.path())?;
    remove_unreferenced_disks(&directory, None).await?;
    assert_eq!(
        names(disks.path()),
        [".workspace-staging", "os-1.qcow2", "workspace-1.raw"]
    );

    Ok(())
}

#[tokio::test]
async fn verification_rejects_a_mismatched_or_incomplete_slot() -> Result<()> {
    let root = tempfile::tempdir()?;
    let directory = VmDirectory::new(root.path());
    let disks = DiskFiles::of(&directory);
    std::fs::create_dir(disks.path())?;
    let slot = directory.slot(CheckpointSlot::One);
    std::fs::create_dir(slot.path())?;
    std::fs::write(
        slot.manifest(),
        header(
            CheckpointKind::Persist,
            3,
            &["os-1.qcow2"],
            &["workspace-1.raw"],
        ),
    )?;
    let error = |result: Result<()>| format!("{:#}", result.unwrap_err());

    assert!(
        error(slot.verify(CheckpointKind::Persist, 2).await)
            .contains("holds generation 3, but the database expects generation 2")
    );
    assert!(
        error(slot.verify(CheckpointKind::Hibernate, 3).await)
            .contains("is a Persist checkpoint, but the database expects Hibernate")
    );
    assert!(error(slot.verify(CheckpointKind::Persist, 3).await).contains("memory.bin"));

    std::fs::write(slot.memory(), b"")?;
    slot.verify(CheckpointKind::Persist, 3).await?;

    let qemu_slot = Slot::from_files(&slot);
    assert!(error(qemu_slot.verify_disks().await).contains("os-1.qcow2"));

    std::fs::write(disks.file("os-1.qcow2"), b"")?;
    std::fs::write(disks.file("workspace-1.raw"), b"")?;
    qemu_slot.verify_disks().await?;

    Ok(())
}
