use std::process::Command;

use anyhow::Result;

fn main_command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_main"));
    for variable in [
        "HAAS_HOST",
        "HAAS_PORT",
        "HAAS_STATE_DIR",
        "HAAS_DATABASE",
        "HAAS_WORKSPACE_URL",
        "HAAS_QEMU_IMAGE",
        "HAAS_QEMU_ACCELERATOR",
    ] {
        command.env_remove(variable);
    }
    command
}

#[test]
fn both_servers_expose_arguments() -> Result<()> {
    for binary in [
        env!("CARGO_BIN_EXE_main"),
        env!("CARGO_BIN_EXE_workspace-server"),
    ] {
        let output = Command::new(binary).arg("--help").output()?;
        assert!(output.status.success());
        let help = String::from_utf8(output.stdout)?;
        for argument in [
            "--host",
            "--port",
            "--state-dir",
            "--database",
            "--qemu-image",
            "--qemu-accelerator",
        ] {
            assert!(help.contains(argument), "Missing {argument}: {help}");
        }
    }
    Ok(())
}

#[test]
fn remote_rejects_explicit_local_options_but_not_defaults() -> Result<()> {
    for option in ["--qemu-image", "--qemu-accelerator"] {
        let output = main_command()
            .args(["--workspace-url", "http://localhost:8788", option, "tcg"])
            .output()?;
        assert_eq!(output.status.code(), Some(2));
        assert!(String::from_utf8_lossy(&output.stderr).contains("cannot be used with"));
    }
    // Use fresh state: URL validation must not depend on a developer database.
    // Reaching URL validation proves default QEMU settings did not conflict.
    let directory = tempfile::tempdir()?;
    let output = main_command()
        .args(["--workspace-url", "file:///tmp/worker"])
        .arg("--state-dir")
        .arg(directory.path())
        .output()?;
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("Workspace URL must use HTTP"));
    Ok(())
}

#[test]
fn arguments_override_environment_and_select_opencode_paths() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let output = main_command()
        .env("HAAS_HOST", "invalid")
        .env("HAAS_PORT", "invalid")
        .env("HAAS_STATE_DIR", directory.path().join("unused"))
        .env("HAAS_WORKSPACE_URL", "not a url")
        .args([
            "--host",
            "127.0.0.1",
            "--port",
            "0",
            "--workspace-url",
            "http://localhost:8788",
        ])
        .arg("--state-dir")
        .arg(directory.path().join("selected"))
        .arg("--opencode-plugin")
        .arg(directory.path().join("missing-plugin"))
        .arg("--opencode-binary")
        .arg(directory.path().join("missing-binary"))
        .output()?;
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("Find the HaaS plugin bundle"));
    assert!(directory.path().join("selected/haas.sqlite").exists());
    assert!(!directory.path().join("unused").exists());
    Ok(())
}

#[test]
fn invalid_accelerator_is_rejected_by_cli() -> Result<()> {
    let output = main_command()
        .args(["--qemu-accelerator", "invalid"])
        .output()?;
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("possible values: kvm, tcg"));
    Ok(())
}

#[test]
fn memory_databases_are_rejected() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let output = main_command()
        .args(["--database", ":memory:", "--state-dir"])
        .arg(directory.path())
        .output()?;
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("Use a SQLite file path"));

    let output = Command::new(env!("CARGO_BIN_EXE_workspace-server"))
        .args(["--database", ":memory:"])
        .output()?;
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("Use a SQLite file path"));
    Ok(())
}

#[test]
fn missing_database_directories_are_not_created() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let database = directory.path().join("missing/haas.sqlite");
    let output = main_command()
        .arg("--database")
        .arg(&database)
        .arg("--state-dir")
        .arg(directory.path().join("state"))
        .output()?;
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("does not exist"));

    let output = Command::new(env!("CARGO_BIN_EXE_workspace-server"))
        .arg("--database")
        .arg(&database)
        .output()?;
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("does not exist"));
    assert!(!directory.path().join("missing").exists());
    Ok(())
}
