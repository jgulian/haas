#[path = "support/scripted.rs"]
mod scripted;

#[allow(dead_code)]
#[path = "support/end_to_end.rs"]
mod support;

use anyhow::Result;
use haas::{session::SessionCreated, workspace::scripted::ScriptedVm};
use serde_json::json;
use support::Environment;

#[test]
fn invalid_scripted_configuration_fails_before_launching_opencode() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("scenario.json");
    for contents in [
        None,
        Some("{invalid"),
        Some(r#"{"version":2,"platform":"linux","sequences":[]}"#),
    ] {
        if let Some(contents) = contents {
            std::fs::write(&path, contents)?;
        }
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_main"))
            .current_dir(root.path())
            .env("HAAS_STATE_DIR", root.path().join("state"))
            .env("HAAS_VM_SCENARIO", &path)
            .output()?;
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("Load scripted VM scenario"));
        assert!(!root.path().join("state").exists());
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires patched OpenCode and compiled plugin; no QEMU"]
async fn scripted_sessions_have_independent_cursors_and_reject_unexpected_tools() -> Result<()> {
    let env = Environment::<ScriptedVm>::start_with(vec![], |archive| {
        scripted::workspace(
            archive,
            vec![scripted::exec(
                "cd '/workspace' && sh -c 'hello'",
                b"",
                "scripted answer",
            )],
            0,
        )
    })
    .await?;
    let client = reqwest::Client::new();
    let archive = tokio::fs::read(&env.archive).await?;
    let create = || async {
        client
            .post(format!("{}/sessions?harness=opencode", env.service_url))
            .header("content-type", "application/gzip")
            .body(archive.clone())
            .send()
            .await?
            .error_for_status()?
            .json::<SessionCreated>()
            .await
    };
    let (first, second) = tokio::try_join!(create(), create())?;
    assert_ne!(first.session_id, second.session_id);
    assert_ne!(first.thread_id, second.thread_id);
    let first_native = env
        .database
        .thread(&first.thread_id)
        .await?
        .unwrap()
        .record()
        .await?
        .unwrap()
        .harness_thread_id;
    let second_native = env
        .database
        .thread(&second.thread_id)
        .await?
        .unwrap()
        .record()
        .await?
        .unwrap()
        .harness_thread_id;
    let next_call = std::sync::atomic::AtomicU64::new(1);
    let call = |session: String, command: &str| {
        client
            .post(format!("{}/internal/tools", env.service_url))
            .json(&json!({
                "thread_id": if session == first.session_id { &first_native } else { &second_native },
                "session_id": session,
                "message_id": "message",
                "call_id": format!("call-{}", next_call.fetch_add(1, std::sync::atomic::Ordering::Relaxed)),
                "origin": {"type": "local"},
                "tool": "bash",
                "args": {"command": command},
            }))
    };

    // A mismatched command must not consume the expected step or execute on the host.
    let marker = env.archive.with_file_name("must-not-exist");
    assert_eq!(
        call(
            first.session_id.clone(),
            &format!("touch {}", marker.display())
        )
        .send()
        .await?
        .status(),
        502
    );
    assert!(!marker.exists());
    for session in [&first, &second] {
        let result: serde_json::Value = call(session.session_id.clone(), "hello")
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(result["disposition"], "handled");
        assert_eq!(result["result"]["output"], "scripted answer");
        assert_eq!(
            call(session.session_id.clone(), "hello")
                .send()
                .await?
                .status(),
            502
        );
        assert_eq!(
            client
                .delete(format!(
                    "{}/sessions/{}",
                    env.service_url, session.session_id
                ))
                .send()
                .await?
                .status(),
            204
        );
    }
    Ok(())
}
