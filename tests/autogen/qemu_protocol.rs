use super::*;
use tokio::net::UnixListener;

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
