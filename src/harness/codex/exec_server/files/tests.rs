use std::{os::unix::fs::symlink, sync::Arc};

use serde_json::json;
use tokio::sync::mpsc;

use super::answer;
use crate::{
    file_store::{FileStore, LocalFileStore},
    harness::{
        codex::{
            exec_server::{ExecRequest, INTERNAL_ERROR},
            host_workspace::answer_on_host,
        },
        relay::Call,
    },
    tools::WorkspaceResult,
};

#[tokio::test]
async fn writing_without_following_symlinks_refuses_a_path_through_a_link() {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join("real")).unwrap();
    std::fs::write(root.path().join("real/notes.txt"), "old\n").unwrap();
    symlink("real", root.path().join("link")).unwrap();
    let file_store: Arc<dyn FileStore> =
        Arc::new(LocalFileStore::open(root.path().join("file-store")).unwrap());
    let (calls, mut asked) = mpsc::channel::<Call<ExecRequest, WorkspaceResult>>(1);
    let workspace_store = file_store.clone();
    tokio::spawn(async move {
        while let Some(call) = asked.recv().await {
            let answer = answer_on_host(&call.request.workspace, &*workspace_store).await;
            call.answer(answer);
        }
    });

    let params = json!({
        "path": format!("file://{}/link/notes.txt", root.path().display()),
        "dataBase64": "bmV3Cg==",
        "followSymlinks": false,
    });
    let refused = answer("fs/writeFile", params, &calls, &*file_store)
        .await
        .unwrap_err();

    assert_eq!(
        (refused.code, refused.message.as_str()),
        (INTERNAL_ERROR, "[Errno 20] Not a directory: 'link'")
    );
    assert_eq!(
        std::fs::read_to_string(root.path().join("real/notes.txt")).unwrap(),
        "old\n"
    );
}
