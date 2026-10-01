use super::*;
use crate::harness::{
    codex::{CodexHarness, CodexHarnessConfig},
    test_support::root,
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
        binary: fake("older", "0.158.0"),
        root: root().to_owned(),
    })
    .await;
    assert!(result.is_err());
}

#[test]
fn every_catalog_model_uses_classic_tools() {
    let native = Upstream::load(root())
        .expect("bun run setup fetched Codex's files")
        .catalog;
    let classic = classic_catalog(&native);
    let slugs = |catalog: &Value| -> Vec<String> {
        catalog["models"]
            .as_array()
            .unwrap()
            .iter()
            .map(|model| model["slug"].as_str().unwrap().to_owned())
            .collect()
    };
    assert_eq!(slugs(&classic), slugs(&native));
    let natives = native["models"].as_array().unwrap();
    for (model, native) in classic["models"].as_array().unwrap().iter().zip(natives) {
        assert!(model["tool_mode"].is_null(), "{}", model["slug"]);
        assert_eq!(model["use_responses_lite"], false);
        assert_eq!(model["supports_search_tool"], false);
        assert!(model["multi_agent_version"].is_null());
        // Only the internal clock tools are taken away.
        let mut tools = native["experimental_supported_tools"].clone();
        tools.as_array_mut().unwrap().retain(|tool| tool != "clock");
        assert_eq!(model["experimental_supported_tools"], tools);
        assert_eq!(
            model["apply_patch_tool_type"],
            native["apply_patch_tool_type"]
        );
    }
}
