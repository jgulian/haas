use serde_json::json;

use super::*;
use crate::harness::{
    codex::{CodexHarness, CodexHarnessConfig},
    test_support::{TestStore, root},
};

#[tokio::test]
async fn only_the_pinned_codex_release_starts() {
    let directory = tempfile::tempdir().unwrap();
    // Another process writes each fake, so no thread here holds it open for writing, which a
    // concurrent test's fork could inherit and make running it fail with ETXTBSY.
    let fake = |name: &str, version: &str| {
        let path = directory.path().join(name);
        let written = std::process::Command::new("sh")
            .args([
                "-c",
                "printf '#!/bin/sh\necho %s\n' \"$2\" > \"$1\" && chmod 755 \"$1\"",
            ])
            .arg("sh")
            .arg(&path)
            .arg(format!("'codex-cli {version}'"))
            .status()
            .unwrap();
        assert!(written.success());
        path
    };
    let release = release();
    let pinned = release["version"].as_str().unwrap();

    assert_eq!(check_version(&fake("pinned", pinned)).await, Ok(()));
    assert_eq!(check_version(&fake("newer", "0.160.0")).await, Err(()));
    assert!(
        check_version(&directory.path().join("missing"))
            .await
            .is_err()
    );
    let result = CodexHarness::start(CodexHarnessConfig {
        binary: Some(fake("older", "0.158.0")),
        root: root().to_owned(),
        file_store: TestStore::new().store,
        auth: None,
        model_url: String::new(),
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
        false,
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

#[test]
fn a_signed_app_server_signs_its_model_calls_with_its_login() {
    let provider = |signed| {
        let args = app_server_args(
            "http://127.0.0.1:1/v1",
            Path::new("/catalog.json"),
            "http://127.0.0.1:2",
            signed,
        );
        args.into_iter()
            .map(|arg| arg.into_string().unwrap())
            .find(|arg| arg.starts_with("model_providers.haas="))
            .expect("the provider is set")
    };
    let expected = |signed| {
        format!(
            "model_providers.haas={{name=\"haas\", base_url=\"http://127.0.0.1:1/v1\", \
             wire_api=\"responses\", requires_openai_auth={signed}, request_max_retries=0, \
             stream_max_retries=0, stream_idle_timeout_ms=86400000}}"
        )
    };
    assert_eq!(provider(true), expected(true));
    assert_eq!(provider(false), expected(false));
}

/// `upstream` with `gpt-5.5`'s catalog entry changed by `change`.
fn with_entry(upstream: &Upstream, change: impl Fn(&mut Value)) -> Upstream {
    let mut catalog = upstream.catalog.clone();
    let models = catalog["models"].as_array_mut().unwrap();
    change(
        models
            .iter_mut()
            .find(|model| model["slug"] == "gpt-5.5")
            .unwrap(),
    );
    Upstream {
        catalog,
        agent_names: Vec::new(),
    }
}

#[test]
fn the_compaction_limit_is_codexs_for_the_model() {
    let upstream = Upstream::load(root()).unwrap();
    assert_eq!(upstream.compact_limit("gpt-5.5"), Some(244_800));
    // A model outside the catalog gets Codex's fallback window.
    assert_eq!(upstream.compact_limit("unlisted"), Some(244_800));
    // A configured limit holds below 90% of the window, and is cut to it above.
    let below = with_entry(&upstream, |entry| {
        entry["auto_compact_token_limit"] = json!(100_000)
    });
    assert_eq!(below.compact_limit("gpt-5.5"), Some(100_000));
    let above = with_entry(&upstream, |entry| {
        entry["auto_compact_token_limit"] = json!(900_000)
    });
    assert_eq!(above.compact_limit("gpt-5.5"), Some(244_800));
    // Without a window, only a configured limit compacts.
    let windowless = |limit: Value| {
        with_entry(&upstream, move |entry| {
            entry["context_window"] = Value::Null;
            entry["max_context_window"] = Value::Null;
            entry["auto_compact_token_limit"] = limit.clone();
        })
    };
    assert_eq!(
        windowless(json!(100_000)).compact_limit("gpt-5.5"),
        Some(100_000)
    );
    assert_eq!(windowless(Value::Null).compact_limit("gpt-5.5"), None);
}
