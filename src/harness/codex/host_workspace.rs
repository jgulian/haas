//! This machine standing in for a workspace's VM in tests, so that Codex's workspace requests
//! really run. Start at [`exec_server_on_host`].

use std::{io::ErrorKind, path::Path, process::Stdio, sync::Arc};

use bytes::Bytes;
use tokio::{io::AsyncWriteExt, process::Command, sync::mpsc};
use uuid::Uuid;

use super::exec_server::{self, ExecRequest, WorkspaceCalls};
use crate::{
    file_store::{FileStore, ObjectKey},
    tools::{
        CommandResult, FileError, ShellRequest, WorkspaceRequest, WorkspaceResult, WorkspaceTool,
    },
};

/// Starts an exec-server whose workspace requests this machine answers as they come, and returns
/// its URL, its caller and each request it answered. File contents move through `file_store`.
pub(super) async fn exec_server_on_host(
    file_store: Arc<dyn FileStore>,
) -> (String, WorkspaceCalls, mpsc::UnboundedReceiver<ExecRequest>) {
    let mut exec = exec_server::start(file_store.clone()).await.unwrap();
    let url = exec.url().to_owned();
    let caller = exec.caller();
    let (answered, requests) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok(call) = exec.next_call().await {
            let answer = answer_on_host(&call.request.workspace, &*file_store).await;
            // Fails only once the test stopped looking at the requests.
            let _ = answered.send(call.request.clone());
            call.answer(answer);
        }
    });
    (url, caller, requests)
}

/// Answers a workspace request as the workspace would, on this machine.
pub(super) async fn answer_on_host(
    request: &WorkspaceRequest,
    file_store: &dyn FileStore,
) -> WorkspaceResult {
    match &request.tool {
        WorkspaceTool::Shell(shell) => WorkspaceResult::Command(run(shell).await),
        WorkspaceTool::ReadFile { path } => match std::fs::read(path) {
            Ok(contents) => {
                let key = ObjectKey::new(format!("files/{}", Uuid::new_v4())).unwrap();
                let size = contents.len() as u64;
                file_store
                    .put_bytes(&key, Bytes::from(contents))
                    .await
                    .unwrap();
                WorkspaceResult::File {
                    key: key.as_str().to_owned(),
                    size,
                }
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {
                WorkspaceResult::FileError(FileError::Missing)
            }
            Err(error) => panic!("read {path}: {error}"),
        },
        WorkspaceTool::WriteFile { path, key } => {
            let contents = file_store
                .get_bytes(&ObjectKey::new(key.clone()).unwrap())
                .await
                .unwrap();
            std::fs::create_dir_all(Path::new(path).parent().unwrap()).unwrap();
            std::fs::write(path, contents).unwrap();
            WorkspaceResult::Written
        }
        other => panic!("Codex asked the workspace for {other:?}"),
    }
}

/// Runs a shell request to completion, its output merged after the fact.
async fn run(shell: &ShellRequest) -> CommandResult {
    let mut child = Command::new(&shell.argv[0])
        .args(&shell.argv[1..])
        .current_dir(&shell.workdir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    stdin
        .write_all(shell.stdin.as_deref().unwrap_or_default().as_bytes())
        .await
        .unwrap();
    drop(stdin);
    let ran = child.wait_with_output().await.unwrap();
    CommandResult {
        output: String::from_utf8([ran.stdout, ran.stderr].concat()).unwrap(),
        exit_code: ran.status.code(),
        session_id: None,
        timed_out: false,
        wall_time_ms: 1,
    }
}
