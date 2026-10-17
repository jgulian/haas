use std::time::Duration;

use tempfile::TempDir;

use super::*;

/// Runs `read` over what a fake app-server writes, `lines`, with `stdin` going to a file;
/// returns what was written back to it.
async fn route(lines: &[Value], pending: Pending, threads: Threads) -> String {
    let directory = TempDir::new().unwrap();
    let written = directory.path().join("stdin");
    let mut output = String::from("not json\n");
    for line in lines {
        output.push_str(&format!("{line}\n"));
    }
    let mut server = Command::new("printf")
        .arg("%s")
        .arg(&output)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut sink = Command::new("sh")
        .args(["-c", "cat > \"$0\""])
        .arg(&written)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    let stdin: Stdin = Arc::new(tokio::sync::Mutex::new(sink.stdin.take().unwrap()));
    let stdout = BufReader::new(server.stdout.take().unwrap());
    timeout(
        Duration::from_secs(5),
        read(stdout, stdin, pending, threads),
    )
    .await
    .expect("read ends when stdout closes");
    server.wait().await.unwrap();
    sink.wait().await.unwrap();
    std::fs::read_to_string(written).unwrap()
}

#[tokio::test]
async fn replies_go_to_their_callers_and_messages_to_their_threads() {
    let pending = Pending::default();
    let (answered, answer) = oneshot::channel();
    let (failed, failure) = oneshot::channel();
    let (unanswered, never) = oneshot::channel();
    pending
        .lock()
        .unwrap()
        .extend([(1, answered), (2, failed), (3, unanswered)]);
    let threads = Threads::default();
    let (to_thread, mut thread) = mpsc::unbounded_channel();
    threads.lock().unwrap().insert("t1".into(), to_thread);
    let (to_gone, gone) = mpsc::unbounded_channel();
    drop(gone);
    threads.lock().unwrap().insert("t2".into(), to_gone);

    let written = route(
        &[
            json!({ "id": 1, "result": { "ok": true } }),
            json!({ "id": 2, "error": { "message": "no" } }),
            json!({ "method": "turn/started", "params": { "threadId": "t1" } }),
            json!({ "id": 9, "method": "item/approve", "params": { "threadId": "t1" } }),
            json!({ "id": 10, "method": "item/approve", "params": { "threadId": "t2" } }),
            json!({ "id": 11, "method": "item/approve", "params": {} }),
            json!({ "method": "account/updated", "params": {} }),
        ],
        pending.clone(),
        threads,
    )
    .await;

    assert_eq!(answer.await.unwrap(), Ok(json!({ "ok": true })));
    assert_eq!(failure.await.unwrap(), Err(json!({ "message": "no" })));
    // A caller still waiting when the app-server's output ends fails.
    assert!(never.await.is_err());
    assert!(pending.lock().unwrap().is_empty());
    let Some(Incoming::Notification { method, params }) = thread.recv().await else {
        panic!("the notification reaches its thread");
    };
    assert_eq!(
        (method.as_str(), params),
        ("turn/started", json!({ "threadId": "t1" }))
    );
    let Some(Incoming::Request { id, method }) = thread.recv().await else {
        panic!("the request reaches its thread");
    };
    assert_eq!((id, method.as_str()), (json!(9), "item/approve"));
    assert!(thread.recv().await.is_none());
    // Requests no thread takes are refused, so Codex doesn't wait on them.
    let refusals: Vec<Value> = written
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(
        refusals,
        [10, 11].map(|id| json!({
            "id": id,
            "error": { "code": -32000, "message": "HaaS does not serve item/approve" },
        }))
    );
}
