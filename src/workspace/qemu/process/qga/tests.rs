use anyhow::Result;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::UnixListener,
    task::JoinHandle,
};

use super::*;

/// What the fake agent does once it has answered the sync.
enum Then {
    /// Answers the command with this reply line.
    Reply(Value),
    /// Closes the connection without answering it.
    Hang,
}

/// A fake agent on `path` serving one connection: it answers the sync after replies left over
/// from earlier connections, unless `synced` is false, in which case it closes at once; then it
/// does `then` and returns the command it was sent.
fn agent(path: &Path, synced: bool, then: Then) -> JoinHandle<Result<Option<Value>>> {
    let listener = UnixListener::bind(path).unwrap();
    tokio::spawn(async move {
        let (socket, _) = listener.accept().await?;
        let (read, mut write) = socket.into_split();
        let mut read = BufReader::new(read);
        let mut sync = Vec::new();
        read.read_until(b'\n', &mut sync).await?;
        assert_eq!(sync[0], DELIMITER);
        let sync: Value = serde_json::from_slice(&sync[1..])?;
        assert_eq!(sync["execute"], "guest-sync-delimited");
        if !synced {
            return Ok(None);
        }
        let id = sync["arguments"]["id"].as_u64().unwrap();
        // A reply to an abandoned command and an abandoned sync's come first.
        let mut replies = b"{\"return\":\"old\"}\n".to_vec();
        for answered in [id + 1, id] {
            replies.push(DELIMITER);
            replies.extend(format!("{{\"return\":{answered}}}\n").into_bytes());
        }
        write.write_all(&replies).await?;
        let mut command = String::new();
        read.read_line(&mut command).await?;
        if let Then::Reply(reply) = then {
            write.write_all(format!("{reply}\n").as_bytes()).await?;
        }
        Ok(Some(serde_json::from_str(&command)?))
    })
}

#[tokio::test]
async fn stale_replies_are_skipped_and_the_commands_return_comes_back() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("qga.sock");
    let peer = agent(&path, true, Then::Reply(json!({ "return": 7 })));
    let returned = agent_request(&path, "guest-get-time", &json!({})).await?;
    assert_eq!(returned, json!(7));
    assert_eq!(
        peer.await??,
        Some(json!({ "execute": "guest-get-time", "arguments": {} }))
    );

    Ok(())
}

#[tokio::test]
async fn an_error_or_a_missing_return_or_a_disconnect_fails_the_request() -> Result<()> {
    let cases = [
        (
            true,
            Then::Reply(json!({ "error": { "class": "GenericError", "desc": "frozen" } })),
            r#"{"class":"GenericError","desc":"frozen"}"#,
        ),
        (true, Then::Reply(json!({})), "guest agent return missing"),
        (true, Then::Hang, "guest agent disconnected"),
        (false, Then::Hang, "guest agent disconnected"),
    ];
    for (synced, then, expected) in cases {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("qga.sock");
        let peer = agent(&path, synced, then);
        let failed = agent_request(&path, "guest-fsfreeze-freeze", &json!({}))
            .await
            .unwrap_err();
        assert_eq!(failed.to_string(), expected);
        peer.await??;
    }

    Ok(())
}
