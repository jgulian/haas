use super::*;
use tokio::net::UnixListener;

async fn serve_checkpoint_failure(listener: UnixListener) -> Result<Vec<String>> {
    let mut commands = Vec::new();

    loop {
        let accepted = timeout(Duration::from_millis(250), listener.accept()).await;
        let (socket, _) = match accepted {
            Ok(accepted) => accepted?,
            Err(_) if commands.iter().any(|command| command == "migrate_cancel") => break,
            Err(_) => bail!("checkpoint client stopped before migration cancellation"),
        };

        let (read, mut write) = socket.into_split();
        let mut lines = BufReader::new(read).lines();
        write.write_all(b"{\"QMP\":{}}\n").await?;

        let capabilities: Value =
            serde_json::from_str(&lines.next_line().await?.context("missing capabilities")?)?;
        assert_eq!(capabilities["execute"], "qmp_capabilities");
        write.write_all(b"{\"id\":0,\"return\":{}}\n").await?;

        let request: Value =
            serde_json::from_str(&lines.next_line().await?.context("missing command")?)?;
        let command = request["execute"]
            .as_str()
            .context("command name must be a string")?
            .to_owned();
        commands.push(command.clone());

        let response = match command.as_str() {
            "stop" | "migrate" | "cont" => json!({"id": 1, "return": {}}),
            "query-migrate" => {
                json!({"id": 1, "return": {"status": "failed", "error-desc": "save failed"}})
            }
            "migrate_cancel" => {
                json!({"id": 1, "error": {"class": "GenericError", "desc": "cancel failed"}})
            }
            other => bail!("unexpected QMP command: {other}"),
        };
        write.write_all(format!("{response}\n").as_bytes()).await?;

        if command == "cont" {
            break;
        }
    }

    Ok(commands)
}

#[tokio::test]
async fn qmp_skips_events_and_propagates_errors() -> Result<()> {
    for fail in [false, true] {
        let dir = tempfile::tempdir()?;

        let path = dir.path().join("qmp.sock");
        let listener = UnixListener::bind(&path)?;

        let peer = tokio::spawn(async move {
            let (socket, _) = listener.accept().await?;

            let (read, mut write) = socket.into_split();
            let mut lines = BufReader::new(read).lines();
            write.write_all(b"{\"QMP\":{}}\n").await?;
            for id in [0, 1] {
                let request: Value = serde_json::from_str(&lines.next_line().await?.unwrap())?;
                assert_eq!(request["id"], id);
                assert_eq!(
                    request["execute"],
                    if id == 0 {
                        "qmp_capabilities"
                    } else {
                        "query-status"
                    }
                );
                write.write_all(b"{\"event\":\"STOP\"}\n").await?;

                let value = if fail && id == 1 {
                    json!({"id":id,"error":{"desc":"test failure"}})
                } else {
                    json!({"id":id,"return":{"running":true}})
                };
                let bytes = format!("{value}\n");
                for part in bytes.as_bytes().chunks(3) {
                    write.write_all(part).await?;
                }
            }
            Ok::<_, anyhow::Error>(())
        });
        let result = qmp_request(path, "query-status", json!({})).await;
        if fail {
            assert!(result.unwrap_err().to_string().contains("test failure"));
        } else {
            assert_eq!(result?["running"], true);
        }
        peer.await??;
    }

    Ok(())
}

#[tokio::test]
async fn checkpoint_resumes_after_migration_cancellation_fails() -> Result<()> {
    let root = tempfile::tempdir()?;
    let runtime = root.path().join("runtime");
    std::fs::create_dir(&runtime)?;

    let listener = UnixListener::bind(runtime.join("qmp.sock"))?;
    let peer = tokio::spawn(serve_checkpoint_failure(listener));
    let child = Command::new("true").spawn()?;
    let vm = Qemu {
        inner: Arc::new(Inner {
            child: Mutex::new(child),
            operations: Mutex::new(()),
            config: Config {
                memory_mib: 1,
                cpus: 1,
                ssh: SshConfig::default(),
                icount: None,
                accelerator: Accelerator::Tcg,
                machine: "test".into(),
                cpu: "test".into(),
                socket_network: false,
            },
            version: json!({}),
            work: RuntimeDirectory {
                path: std::fs::canonicalize(&runtime)?,
            },
            network: Mutex::new(None),
        }),
    };

    let result = vm.capture(root.path().join("checkpoint"), false).await;
    assert!(
        result.is_err(),
        "injected checkpoint failure should propagate"
    );

    let commands = peer.await??;
    assert!(
        commands.iter().any(|command| command == "cont"),
        "checkpoint recovery did not resume the stopped VM; commands: {commands:?}"
    );

    Ok(())
}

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
