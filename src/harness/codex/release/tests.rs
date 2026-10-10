use super::*;
use crate::harness::{
    codex::{CodexHarness, CodexHarnessConfig},
    test_support::{TestStore, root},
};

#[tokio::test]
async fn only_the_pinned_codex_release_starts() {
    let directory = tempfile::tempdir().unwrap();
    let fake = |name: &str, version: &str| {
        let path = directory.path().join(name);
        std::fs::write(&path, format!("#!/bin/sh\necho 'codex-cli {version}'\n")).unwrap();
        std::fs::set_permissions(&path, std::os::unix::fs::PermissionsExt::from_mode(0o755))
            .unwrap();
        path
    };
    let release: Value = serde_json::from_str(RELEASE).unwrap();
    let pinned = release["version"].as_str().unwrap();

    assert!(check_version(&fake("pinned", pinned)).await.is_ok());
    assert!(check_version(&fake("newer", "0.160.0")).await.is_err());
    assert!(
        check_version(&directory.path().join("missing"))
            .await
            .is_err()
    );
    let result = CodexHarness::start(CodexHarnessConfig {
        binary: Some(fake("older", "0.158.0")),
        root: root().to_owned(),
        file_store: TestStore::new().store,
    })
    .await;
    assert!(result.is_err());
}

#[test]
fn the_app_server_lists_exec_tools_through_the_code_mode_host() {
    let args = app_server_args(
        "http://127.0.0.1:1/v1",
        Path::new("/catalog.json"),
        "http://127.0.0.1:2",
    );
    let position = args
        .iter()
        .position(|arg| arg == "--code-mode-host")
        .expect("the host flag is set");
    assert_eq!(args[position + 1], "http://127.0.0.1:2");
    let disabled: Vec<&OsString> = args
        .windows(2)
        .filter(|pair| pair[0] == "--disable")
        .map(|pair| &pair[1])
        .collect();
    assert_eq!(disabled, ["goals"]);
}
