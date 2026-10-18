//! The exec-server's file operations. Reading and writing a file that may follow symbolic links
//! go through the workspace's `read_file` and `write_file`, which always do, with the contents in
//! the file store; everything else runs `files.py` in the workspace. Start at [`answer`].

use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

#[cfg(test)]
mod tests;

use super::{ErrorAnswer, NOT_FOUND, WorkspaceCalls, ask_workspace, shell, workspace_path};
use crate::{
    file_store::{FileStore, ObjectKey},
    tools::{FileError, WorkspaceResult, WorkspaceTool},
};

const FILES: &str = include_str!("files.py");

/// `fs/readFile`'s parameters, as far as they are followed.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReadFile {
    path: String,
}

/// `fs/writeFile`'s parameters, as far as they are followed.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WriteFile {
    path: String,
    data_base64: String,
}

/// What `files.py` prints.
#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum ScriptAnswer {
    Result(Value),
    Error(ErrorAnswer),
}

/// Answers the file operation `method`.
pub(super) async fn answer(
    method: &str,
    params: Value,
    calls: &WorkspaceCalls,
    file_store: &dyn FileStore,
) -> Result<Value, ErrorAnswer> {
    let follows_symlinks = params["followSymlinks"].as_bool() != Some(false);
    match method {
        "fs/readFile" if follows_symlinks => {
            read_file(serde_json::from_value(params)?, calls, file_store).await
        }
        "fs/writeFile" if follows_symlinks => {
            write_file(serde_json::from_value(params)?, calls, file_store).await
        }
        "fs/getMetadata" | "fs/readDirectory" | "fs/createDirectory" | "fs/remove" | "fs/copy"
        | "fs/canonicalize" | "fs/readFile" | "fs/writeFile" => {
            run_script(method, params, calls).await
        }
        _ => Err(ErrorAnswer::invalid_request(format!(
            "{method} is not supported"
        ))),
    }
}

async fn read_file(
    read: ReadFile,
    calls: &WorkspaceCalls,
    file_store: &dyn FileStore,
) -> Result<Value, ErrorAnswer> {
    let path = workspace_path(&read.path)?;
    let key = match ask_workspace(calls, WorkspaceTool::ReadFile { path }, None).await {
        Some(WorkspaceResult::File { key, .. }) => key,
        answer => return Err(failure(answer)),
    };
    let key = ObjectKey::new(key).expect("the workspace names valid keys");
    let contents = file_store.get_bytes(&key).await.map_err(|error| {
        ErrorAnswer::internal_error(format!("read {key} from the file store: {error:#}"))
    })?;
    Ok(json!({"dataBase64": STANDARD.encode(contents)}))
}

async fn write_file(
    write: WriteFile,
    calls: &WorkspaceCalls,
    file_store: &dyn FileStore,
) -> Result<Value, ErrorAnswer> {
    let path = workspace_path(&write.path)?;
    let contents = STANDARD.decode(&write.data_base64)?;
    let key = ObjectKey::new(format!("files/{}", Uuid::new_v4())).expect("the key is valid");
    file_store
        .put_bytes(&key, Bytes::from(contents))
        .await
        .map_err(|error| {
            ErrorAnswer::internal_error(format!("write {key} to the file store: {error:#}"))
        })?;
    let tool = WorkspaceTool::WriteFile {
        path,
        key: key.as_str().to_owned(),
    };
    match ask_workspace(calls, tool, None).await {
        Some(WorkspaceResult::Written) => Ok(json!({})),
        answer => Err(failure(answer)),
    }
}

/// Runs `files.py` for `method` in the workspace. A file to write goes on its standard input,
/// since it may not fit in an argument.
async fn run_script(
    method: &str,
    mut params: Value,
    calls: &WorkspaceCalls,
) -> Result<Value, ErrorAnswer> {
    let contents = match params
        .as_object_mut()
        .and_then(|params| params.remove("dataBase64"))
    {
        Some(Value::String(contents)) => Some(contents),
        Some(other) => {
            return Err(ErrorAnswer::invalid_request(format!(
                "dataBase64 is not a string: {other}"
            )));
        }
        None => None,
    };
    let argv = vec![
        "python3".to_owned(),
        "-c".to_owned(),
        FILES.to_owned(),
        method.to_owned(),
        params.to_string(),
    ];
    let mut request = shell(argv, "/".to_owned());
    request.stdin = contents;
    let command = match ask_workspace(calls, WorkspaceTool::Shell(request), None).await {
        Some(WorkspaceResult::Command(command)) => command,
        answer => return Err(failure(answer)),
    };
    let exit_code = command
        .exit_code
        .expect("a shell request without a yield time is answered once its command exits");
    if exit_code != 0 {
        return Err(ErrorAnswer::internal_error(format!(
            "files.py exited with {exit_code}: {}",
            command.output
        )));
    }
    match serde_json::from_str(&command.output)? {
        ScriptAnswer::Result(result) => Ok(result),
        ScriptAnswer::Error(error) => Err(error),
    }
}

/// Why a file operation failed, from a workspace answer that isn't its success: what the
/// workspace's files refused, why it couldn't run the request, or that the relay's owner is gone.
fn failure(answer: Option<WorkspaceResult>) -> ErrorAnswer {
    match answer {
        Some(WorkspaceResult::FileError(FileError::Missing)) => ErrorAnswer {
            code: NOT_FOUND,
            message: FileError::Missing.to_string(),
        },
        Some(WorkspaceResult::FileError(refused)) => {
            ErrorAnswer::invalid_request(refused.to_string())
        }
        Some(WorkspaceResult::Error(error)) => ErrorAnswer::internal_error(error),
        None => ErrorAnswer::internal_error("the workspace is gone"),
        Some(other) => panic!("the workspace answered a file operation with {other:?}"),
    }
}
