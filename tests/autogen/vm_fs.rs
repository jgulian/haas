use anyhow::Result;

use super::publish;

#[test]
fn publish_never_replaces_existing_directory() -> Result<()> {
    let root = tempfile::tempdir()?;

    let from = root.path().join("staging");
    let to = root.path().join("checkpoint");
    std::fs::create_dir(&from)?;
    std::fs::create_dir(&to)?;
    std::fs::write(from.join("manifest"), "new")?;
    assert!(publish(&from, &to).is_err());
    assert!(from.join("manifest").exists());
    assert!(!to.join("manifest").exists());
    std::fs::remove_dir(&to)?;

    publish(&from, &to)?;
    assert!(to.join("manifest").exists());
    Ok(())
}
