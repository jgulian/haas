#[path = "support/opencode.rs"]
mod opencode_support;

use anyhow::Result;
use axum::{Json, Router, routing::post};
use haas::harness::{HarnessManager, ThreadOptions, opencode::OpenCode};
use haas::{
    database::{Database, SqliteStore},
    workspace::{LocalWorkspaceManager, WorkspaceConfig, qemu::Qemu},
};
use serde_json::{Value, json};
use std::{path::Path, sync::Arc, time::Duration};
use tokio::{
    net::TcpStream,
    time::{sleep, timeout},
};

#[cfg(target_os = "linux")]
use std::os::unix::fs::PermissionsExt;

#[cfg(target_os = "linux")]
fn fake_server(directory: &Path, announcement: &str) -> Result<std::path::PathBuf> {
    let binary = directory.join("fake-opencode");
    std::fs::write(
        &binary,
        format!(
            "#!/bin/sh\n[ \"$*\" = 'serve --hostname 127.0.0.1 --port 0' ] || exit 2\necho $$ > child.pid\necho '{announcement}'\nexec sleep 300\n"
        ),
    )?;
    std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o755))?;
    Ok(binary)
}

#[cfg(target_os = "linux")]
async fn assert_child_stopped(directory: &Path) -> Result<()> {
    let pid = tokio::fs::read_to_string(directory.join("child.pid")).await?;
    let process = format!("/proc/{}", pid.trim());
    timeout(Duration::from_secs(5), async {
        while Path::new(&process).exists() {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn construction_launches_and_drop_stops_server() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let binary = fake_server(
        directory.path(),
        "opencode server listening on http://127.0.0.1:12345",
    )?;
    let (manager, _server) = start(binary, directory.path(), false).await?;
    assert_eq!(manager.server_url(), "http://127.0.0.1:12345");
    // Different harness implementations can share the same async interface.
    let manager: Box<dyn HarnessManager> = Box::new(manager);
    drop(manager);
    assert_child_stopped(directory.path()).await
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn failed_startup_stops_child() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let binary = fake_server(
        directory.path(),
        "opencode server listening on http://127.0.0.1:invalid",
    )?;
    assert!(start(binary, directory.path(), false).await.is_err());
    assert_child_stopped(directory.path()).await
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn thread_models_need_no_config_endpoint() -> Result<()> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    // Only session creation is supported; any /config request fails.
    let app = Router::new().route(
        "/session",
        post(|Json(body): Json<Value>| async move {
            assert_eq!(
                body["metadata"]["haas_thread_options"]["model"],
                "test/small"
            );
            Json(json!({"id": "native-child"}))
        }),
    );
    let server = tokio::spawn(async move { axum::serve(listener, app).await });
    let directory = tempfile::tempdir()?;
    let binary = fake_server(
        directory.path(),
        &format!("opencode server listening on http://{address}"),
    )?;
    let result = async {
        let (manager, _callbacks) = start(binary, directory.path(), false).await?;
        let id = manager
            .start_thread(ThreadOptions {
                model: Some("test/small".into()),
                ..Default::default()
            })
            .await?;
        assert_eq!(id, "native-child");
        for model in ["large", "small", "", "provider/", "/model"] {
            let error = manager
                .start_thread(ThreadOptions {
                    model: Some(model.into()),
                    ..Default::default()
                })
                .await
                .unwrap_err();
            assert_eq!(error.to_string(), "Expected provider/model");
        }
        Ok::<_, anyhow::Error>(())
    }
    .await;
    server.abort();
    result
}

#[tokio::test]
#[ignore = "requires the patched OpenCode executable in .haas/bin/opencode"]
async fn real_opencode_lifetime() -> Result<()> {
    let directory = tempfile::tempdir()?;
    std::fs::write(
        directory.path().join("opencode.json"),
        r#"{"autoupdate":false,"share":"disabled"}"#,
    )?;
    let binary = Path::new(env!("CARGO_MANIFEST_DIR")).join(".haas/bin/opencode");
    let (manager, _server) = start(binary, directory.path(), true).await?;
    let address = manager
        .server_url()
        .strip_prefix("http://")
        .unwrap()
        .to_owned();
    drop(TcpStream::connect(&address).await?);
    drop(manager);
    timeout(Duration::from_secs(5), async {
        while TcpStream::connect(&address).await.is_ok() {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    Ok(())
}

async fn start(
    binary: impl AsRef<Path>,
    directory: &Path,
    real: bool,
) -> Result<(OpenCode, opencode_support::Server)> {
    let database = Database::new(Arc::new(SqliteStore::open(":memory:").await?));
    let workspaces = Arc::new(LocalWorkspaceManager::<Qemu>::new(
        database.clone(),
        directory.join("workspaces"),
        WorkspaceConfig::default(),
    )?);
    let plugin = Path::new(env!("CARGO_MANIFEST_DIR")).join(if real {
        ".haas/build/plugin.js"
    } else {
        "third_party/opencode/plugin.ts"
    });

    let (harness, server, _) =
        opencode_support::start(binary, directory, plugin, database, workspaces).await?;
    Ok((harness, server))
}
