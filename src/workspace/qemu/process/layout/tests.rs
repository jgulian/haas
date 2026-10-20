use super::*;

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
