use std::{
    fs,
    io::Read,
    os::unix::{fs::PermissionsExt, process::CommandExt},
    path::Path,
    process::Command,
    time::{Duration, Instant},
};

use bytes::Bytes;
use tempfile::TempDir;

use super::*;
use crate::{
    harness::{
        image::INVALID,
        test_support::{PNG, TestStore, run_locally},
    },
    tools::WorkspaceResult,
};

struct Workspace {
    dir: TempDir,
}

impl Workspace {
    fn new() -> Self {
        Self {
            dir: TempDir::new().unwrap(),
        }
    }

    fn root(&self) -> String {
        self.dir.path().to_string_lossy().into_owned()
    }

    fn path(&self, relative: &str) -> String {
        format!("{}/{relative}", self.root())
    }

    fn write(&self, relative: &str, contents: &str) {
        let path = self.dir.path().join(relative);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, contents).unwrap();
    }

    /// Plan the call, run its workspace request here, and format the result. Each call gets its
    /// own ID, as OpenCode's do, so concurrent tests write different output files.
    fn call(&self, tool: &str, input: Value) -> CallOutcome {
        let call_id = format!("test_{}", uuid::Uuid::new_v4().simple());
        self.call_with(tool, &call_id, input)
    }

    fn call_with(&self, tool: &str, call_id: &str, input: Value) -> CallOutcome {
        let root = self.root();
        let place = place(&root);
        match plan(tool, call_id, &input, &place).expect("a translated tool") {
            Plan::Done(outcome) => outcome,
            Plan::Workspace { request, context } => {
                let result = run_locally(&request);
                finish(tool, &input, &context, Ok(result), &place)
            }
            Plan::Client => panic!("{tool} goes to the client"),
            Plan::Agent { .. } => panic!("only `task` makes agent requests"),
        }
    }
}

/// A file the code under test writes outside the test's own directory, at the path it plans for
/// the guest, removed when the test ends however it ends.
struct Outside(String);

impl Drop for Outside {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

/// Where a call runs: `root`, which is also the worktree, with no instructions loaded.
fn place(root: &str) -> Place<'_> {
    Place {
        directory: root,
        worktree: root,
        loaded: Vec::new(),
    }
}

fn output(outcome: CallOutcome) -> String {
    match outcome {
        CallOutcome::Completed { output, .. } => output,
        CallOutcome::Failed(error) => panic!("the call failed: {error}"),
        CallOutcome::Aborted => panic!("the call was aborted"),
    }
}

fn error(outcome: CallOutcome) -> String {
    match outcome {
        CallOutcome::Failed(error) => error,
        CallOutcome::Completed { output, .. } => panic!("the call succeeded: {output}"),
        CallOutcome::Aborted => panic!("the call was aborted"),
    }
}

#[test]
fn bash_runs_in_the_workdir_and_formats_like_opencode() {
    let workspace = Workspace::new();
    workspace.write("sub/file.txt", "");
    let outcome = workspace.call(
        "bash",
        json!({ "command": "pwd; echo err >&2", "workdir": "sub" }),
    );
    let CallOutcome::Completed {
        output,
        title,
        metadata,
        ..
    } = outcome
    else {
        panic!("bash failed");
    };
    assert_eq!(output, format!("{}\nerr\n", workspace.path("sub")));
    assert_eq!(title, "pwd; echo err >&2");
    assert_eq!(metadata["exit"], 0);
    assert_eq!(metadata["truncated"], false);

    assert_eq!(output_of(&workspace, "true"), "(no output)");
    assert_eq!(
        error(workspace.call("bash", json!({ "command": "true", "timeout": -5 }))),
        "Invalid timeout value: -5. Timeout must be a positive number."
    );
}

fn output_of(workspace: &Workspace, command: &str) -> String {
    output(workspace.call("bash", json!({ "command": command })))
}

#[test]
fn bash_keeps_the_tail_and_saves_the_full_output_in_the_workspace() {
    let workspace = Workspace::new();
    let call_id = format!("test_{}", uuid::Uuid::new_v4().simple());
    let file = format!("{TRUNCATION_DIR}/tool_{call_id}");
    let _saved = Outside(file.clone());
    let outcome = workspace.call_with("bash", &call_id, json!({ "command": "seq 1 3000" }));
    let output = output(outcome);
    // The last 2000 of the 3001 pieces between newlines, the empty one after `3000` included.
    let header = format!("...output truncated...\n\nFull output saved to: {file}\n\n");
    assert!(output.starts_with(&format!("{header}1002\n1003\n")));
    assert!(output.ends_with("\n2999\n3000\n"));
    assert_eq!(
        output.len() - header.len(),
        (1002..=3000)
            .map(|n: u32| n.to_string().len() + 1)
            .sum::<usize>()
    );
    let saved = fs::read_to_string(&file).unwrap();
    assert!(saved.starts_with("1\n2\n") && saved.ends_with("3000\n"));

    // Short output leaves no file behind.
    let call_id = format!("test_{}", uuid::Uuid::new_v4().simple());
    let file = format!("{TRUNCATION_DIR}/tool_{call_id}");
    let _short = Outside(file.clone());
    workspace.call_with("bash", &call_id, json!({ "command": "echo hi" }));
    assert!(!Path::new(&file).exists());
}

#[test]
fn bash_ends_when_the_command_exits_though_a_background_job_holds_its_output() {
    let workspace = Workspace::new();
    let started = Instant::now();
    let job = output_of(&workspace, "sleep 5 & echo $!");
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "{:?}",
        started.elapsed()
    );
    let job: u32 = job.trim_end().parse().unwrap();
    assert!(
        Command::new("kill")
            .arg(job.to_string())
            .status()
            .unwrap()
            .success()
    );
}

#[test]
fn a_terminated_command_prints_what_it_wrote() {
    let directory = TempDir::new().unwrap();
    let file = directory.path().join("tool_output");
    // Standard error joins standard output, as in the workspace.
    let (mut reader, writer) = std::io::pipe().unwrap();
    let mut child = Command::new("bash")
        .args(["-c", BASH, "bash", "echo partial; sleep 10"])
        .arg(&file)
        .process_group(0)
        .stdout(writer.try_clone().unwrap())
        .stderr(writer)
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while fs::read_to_string(&file).ok().as_deref() != Some("partial\n") {
        assert!(Instant::now() < deadline, "the command never wrote");
        std::thread::sleep(Duration::from_millis(10));
    }
    let group = format!("-{}", child.id());
    assert!(
        Command::new("kill")
            .args(["-TERM", "--", &group])
            .status()
            .unwrap()
            .success()
    );
    let mut output = String::new();
    reader.read_to_string(&mut output).unwrap();

    assert_eq!(output, "partial\n");
    assert_eq!(child.wait().unwrap().code(), Some(143));
    assert!(!file.exists(), "short output leaves no file behind");
}

#[test]
fn a_timed_out_command_gets_opencodes_shell_metadata() {
    let result = CommandResult {
        output: "partial\n".into(),
        exit_code: None,
        session_id: None,
        timed_out: true,
        wall_time_ms: 1100,
    };
    let context = json!({ "timeout_ms": 1000, "file": "/tmp/x" });
    let outcome = finish_bash(
        &json!({ "command": "sleep 5", "timeout": 1000 }),
        &context,
        result,
    );
    assert_eq!(
        output(outcome),
        "partial\n\n\n<shell_metadata>\nshell tool terminated command after exceeding timeout 1000 \
         ms. If this command is expected to take longer and is not waiting for interactive input, \
         retry with a larger timeout value in milliseconds.\n</shell_metadata>"
    );
}

#[test]
fn read_numbers_lines_and_reports_what_is_left() {
    let workspace = Workspace::new();
    workspace.write("a.txt", "one\r\ntwo\rthree\n");
    let file = workspace.path("a.txt");
    assert_eq!(
        output(workspace.call("read", json!({ "filePath": "a.txt" }))),
        format!(
            "<path>{file}</path>\n<type>file</type>\n<content>\n1: one\n2: two\n3: three\n\n\
             (End of file - total 3 lines)\n</content>"
        )
    );
    assert_eq!(
        output(workspace.call("read", json!({ "filePath": file, "offset": 2, "limit": 1 }))),
        format!(
            "<path>{file}</path>\n<type>file</type>\n<content>\n2: two\n\n\
             (Showing lines 2-2 of 3. Use offset=3 to continue.)\n</content>"
        )
    );
    assert_eq!(
        error(workspace.call("read", json!({ "filePath": file, "offset": 9 }))),
        "Offset 9 is out of range for this file (3 lines)"
    );
    assert_eq!(
        error(workspace.call("read", json!({ "filePath": workspace.path("A.tx") }))),
        format!(
            "File not found: {}\n\nDid you mean one of these?\n{file}",
            workspace.path("A.tx")
        )
    );
    workspace.write("image.bmp", "BM\0\0\0\0");
    assert_eq!(
        error(workspace.call("read", json!({ "filePath": workspace.path("image.bmp") }))),
        format!("Cannot read binary file: {}", workspace.path("image.bmp"))
    );
}

#[test]
fn read_lists_directories_and_attaches_nested_instructions_once() {
    let workspace = Workspace::new();
    workspace.write("sub/AGENTS.md", "Be terse.");
    workspace.write("sub/code.rs", "fn main() {}\n");
    workspace.write("sub/inner/b.txt", "");
    let listing = output(workspace.call("read", json!({ "filePath": workspace.path("sub") })));
    assert!(
        listing.ends_with("<entries>\nAGENTS.md\ncode.rs\ninner/\n\n(3 entries)\n</entries>"),
        "{listing}"
    );

    let code = workspace.call("read", json!({ "filePath": workspace.path("sub/code.rs") }));
    let CallOutcome::Completed {
        output, metadata, ..
    } = code
    else {
        panic!("the read failed");
    };
    let agents = workspace.path("sub/AGENTS.md");
    assert!(
        output.ends_with(&format!(
            "</content>\n\n<system-reminder>\nInstructions from: {agents}\nBe terse.\n\
             </system-reminder>"
        )),
        "{output}"
    );
    assert_eq!(metadata["loaded"], json!([agents]));
}

#[test]
fn write_and_edit_change_files_like_opencode() {
    let workspace = Workspace::new();
    let CallOutcome::Completed {
        output: wrote,
        title,
        ..
    } = workspace.call(
        "write",
        json!({ "filePath": "dir/a.txt", "content": "alpha\n    beta\nalpha\n" }),
    )
    else {
        panic!("the write failed");
    };
    assert_eq!(wrote, "Wrote file successfully.");
    assert_eq!(title, "dir/a.txt");
    let file = workspace.path("dir/a.txt");
    let edit = |old: &str, new: &str, all: bool| {
        workspace.call(
            "edit",
            json!({ "filePath": file, "oldString": old, "newString": new, "replaceAll": all }),
        )
    };

    assert_eq!(
        error(edit("alpha", "gamma", false)),
        "Found multiple matches for oldString. Provide more surrounding context to make the \
         match unique."
    );
    assert_eq!(
        output(edit("beta", "b", false)),
        "Edit applied successfully."
    );
    assert_eq!(
        output(edit("alpha", "[$&]", true)),
        "Edit applied successfully."
    );
    assert_eq!(
        fs::read_to_string(&file).unwrap(),
        "[alpha]\n    b\n[alpha]\n"
    );
    // An exact match is any substring; a line that only matches trimmed is replaced whole.
    assert_eq!(
        output(edit("  b", "c", false)),
        "Edit applied successfully."
    );
    assert_eq!(
        fs::read_to_string(&file).unwrap(),
        "[alpha]\n  c\n[alpha]\n"
    );
    assert_eq!(
        output(edit(" c  ", "d", false)),
        "Edit applied successfully."
    );
    assert_eq!(fs::read_to_string(&file).unwrap(), "[alpha]\nd\n[alpha]\n");
    assert_eq!(
        error(edit("delta", "d", false)),
        "Could not find oldString in the file. It must match exactly, including whitespace, \
         indentation, and line endings."
    );

    workspace.write("crlf.txt", "\u{feff}one\r\ntwo\r\n");
    let crlf = workspace.path("crlf.txt");
    let edited = workspace.call(
        "edit",
        json!({ "filePath": crlf, "oldString": "one\ntwo", "newString": "1\n2" }),
    );
    assert_eq!(output(edited), "Edit applied successfully.");
    assert_eq!(fs::read_to_string(&crlf).unwrap(), "\u{feff}1\r\n2\r\n");
}

#[test]
fn file_tools_fail_as_effects_file_system_fails() {
    let workspace = Workspace::new();
    workspace.write("a.txt", "alpha\n");
    workspace.write("dir/b.txt", "beta\n");
    let file = workspace.path("a.txt");
    let directory = workspace.path("dir");

    assert_eq!(
        error(workspace.call("read", json!({ "filePath": format!("{file}/inner") }))),
        format!("BadResource: FileSystem.stat ({file}/inner)")
    );
    assert_eq!(
        error(workspace.call(
            "write",
            json!({ "filePath": format!("{file}/inner"), "content": "x" })
        )),
        format!("BadResource: FileSystem.writeFile ({file}/inner)")
    );
    assert_eq!(
        error(workspace.call("write", json!({ "filePath": directory, "content": "x" }))),
        format!("BadResource: FileSystem.readFile ({directory})")
    );
    assert_eq!(
        error(workspace.call(
            "apply_patch",
            json!({ "patchText": "*** Begin Patch\n*** Delete File: gone.txt\n*** End Patch" })
        )),
        format!(
            "apply_patch verification failed: NotFound: FileSystem.readFile ({})",
            workspace.path("gone.txt")
        )
    );

    fs::set_permissions(&file, fs::Permissions::from_mode(0o000)).unwrap();
    // Permissions don't bind root, so the tests must run as another user.
    assert!(fs::read(&file).is_err(), "the tests run as root");
    assert_eq!(
        error(workspace.call("read", json!({ "filePath": file }))),
        format!("PermissionDenied: FileSystem.open ({file})")
    );
    assert_eq!(
        error(workspace.call(
            "edit",
            json!({ "filePath": file, "oldString": "alpha", "newString": "beta" })
        )),
        format!("PermissionDenied: FileSystem.readFile ({file})")
    );
    fs::set_permissions(&file, fs::Permissions::from_mode(0o444)).unwrap();
    assert_eq!(
        error(workspace.call("write", json!({ "filePath": file, "content": "x" }))),
        format!("PermissionDenied: FileSystem.writeFile ({file})")
    );
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o000)).unwrap();
    assert_eq!(
        error(workspace.call("read", json!({ "filePath": directory }))),
        format!(
            "Filesystem operation failed: readDirectoryEntries: EACCES: permission denied, \
             scandir '{directory}'"
        )
    );
    assert_eq!(
        error(workspace.call("read", json!({ "filePath": format!("{directory}/b.txt") }))),
        format!("PermissionDenied: FileSystem.stat ({directory}/b.txt)")
    );
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o755)).unwrap();
}

#[test]
fn apply_patch_applies_every_file_or_none() {
    let workspace = Workspace::new();
    workspace.write("a.txt", "one\ntwo\n");
    workspace.write("gone.txt", "bye\n");
    let patch = "*** Begin Patch\n*** Add File: new/b.txt\n+b\n*** Update File: a.txt\n@@\n one\n\
                 -two\n+2\n*** Delete File: gone.txt\n*** End Patch";
    let CallOutcome::Completed { output, title, .. } =
        workspace.call("apply_patch", json!({ "patchText": patch }))
    else {
        panic!("the patch failed");
    };
    assert_eq!(
        output,
        "Success. Updated the following files:\nA new/b.txt\nM a.txt\nD gone.txt"
    );
    assert_eq!(title, output);
    assert_eq!(
        fs::read_to_string(workspace.path("a.txt")).unwrap(),
        "one\n2\n"
    );
    assert_eq!(
        fs::read_to_string(workspace.path("new/b.txt")).unwrap(),
        "b\n"
    );
    assert!(!Path::new(&workspace.path("gone.txt")).exists());

    let failing = "*** Begin Patch\n*** Add File: c.txt\n+c\n*** Update File: a.txt\n@@\n\
                   -zero\n+0\n*** End Patch";
    assert_eq!(
        error(workspace.call("apply_patch", json!({ "patchText": failing }))),
        format!(
            "apply_patch verification failed: Error: Failed to find expected lines in {}:\nzero",
            workspace.path("a.txt")
        )
    );
    assert!(!Path::new(&workspace.path("c.txt")).exists());
    assert_eq!(
        error(workspace.call(
            "apply_patch",
            json!({ "patchText": "*** Begin Patch\n*** End Patch" })
        )),
        "patch rejected: empty patch"
    );
}

#[test]
fn glob_and_grep_search_with_ripgrep() {
    let workspace = Workspace::new();
    workspace.write("src/a.rs", "fn main() {}\n");
    workspace.write("src/b.txt", "main\n");
    assert_eq!(
        output(workspace.call("glob", json!({ "pattern": "*.rs" }))),
        workspace.path("src/a.rs")
    );
    assert_eq!(
        output(workspace.call("glob", json!({ "pattern": "*.py" }))),
        "No files found"
    );
    assert_eq!(
        error(workspace.call("glob", json!({ "pattern": "*", "path": "src/a.rs" }))),
        format!(
            "glob path must be a directory: {}",
            workspace.path("src/a.rs")
        )
    );
    assert_eq!(
        output(workspace.call("grep", json!({ "pattern": "fn main", "include": "*.rs" }))),
        format!(
            "Found 1 matches\n{}:\n  Line 1: fn main() {{}}\n",
            workspace.path("src/a.rs")
        )
    );
    assert_eq!(
        output(workspace.call("grep", json!({ "pattern": "absent" }))),
        "No files found"
    );
    assert!(error(workspace.call("grep", json!({ "pattern": "(" }))).contains("regex parse error"));
}

#[test]
fn questions_go_to_the_client_as_they_are() {
    let place = place("/w");
    let input = json!({ "questions": [{ "question": "Which?", "options": [] }] });
    assert!(matches!(
        plan("question", "c", &input, &place),
        Some(Plan::Client)
    ));
}

#[test]
fn paths_resolve_like_node() {
    assert_eq!(resolve("/w", "a/../b/./c"), "/w/b/c");
    assert_eq!(resolve("/w", "/abs//x/"), "/abs/x");
    assert_eq!(relative("/w", "/w/a/b"), "a/b");
    assert_eq!(relative("/w/a", "/w/b"), "../b");
    assert_eq!(relative("/w", "/w"), "");
    assert_eq!(parent("/w/a"), "/w");
    assert_eq!(parent("/a"), "/");
}

#[tokio::test]
async fn reading_an_image_attaches_it() {
    let workspace = Workspace::new();
    let png = PNG;
    fs::write(workspace.dir.path().join("frame.PNG"), png).unwrap();
    let root = workspace.root();
    let place = place(&root);
    let input = json!({ "filePath": "frame.PNG" });
    let Some(Plan::Workspace { request, .. }) = plan("read", "call_1", &input, &place) else {
        panic!("an image read is a workspace call");
    };
    assert_eq!(
        request,
        WorkspaceTool::ReadFile {
            path: workspace.path("frame.PNG")
        }
    );

    let store = TestStore::new();
    let WorkspaceResult::File { key, .. } = store.read_locally(&request).await else {
        panic!("the image is copied into the file store");
    };
    let image = Image::read(&*store.store, &key, IMAGE_MODE).await.unwrap();
    let CallOutcome::Completed {
        output,
        title,
        metadata,
        attachment: Some(image),
    } = finish_image(&input, image, &place)
    else {
        panic!("the image is attached");
    };
    assert_eq!(output, "Image read successfully");
    assert_eq!(title, "frame.PNG");
    assert_eq!(
        metadata,
        json!({ "preview": "Image read successfully", "truncated": false, "loaded": [] })
    );
    assert_eq!(image.mime, "image/png");
    let stored = Image::store(
        &*store.store,
        "image/png".into(),
        Bytes::copy_from_slice(png),
    );
    assert_eq!(image.url, stored.await.unwrap().url);

    let CallOutcome::Completed {
        output, attachment, ..
    } = finish_image(&input, Err(INVALID), &place)
    else {
        panic!("a file that is not an image still completes");
    };
    assert_eq!(
        output,
        "Image read successfully\n\n[1 image omitted: could not be resized below the image size limit.]"
    );
    assert!(attachment.is_none());
}

#[test]
fn a_refused_image_read_fails_as_opencode_fails_it() {
    let place = place("/work");
    let input = json!({ "filePath": "frame.png" });
    let refused = |refused| error(refuse_image(&input, refused, &place));

    assert_eq!(
        refused(FileError::Missing),
        "File not found: /work/frame.png"
    );
    assert_eq!(
        refused(FileError::NotDirectory),
        "BadResource: FileSystem.stat (/work/frame.png)"
    );
    assert_eq!(
        refused(FileError::SymlinkLoop),
        "BadResource: FileSystem.stat (/work/frame.png)"
    );
    assert_eq!(
        refused(FileError::NameTooLong),
        "Unknown: FileSystem.stat (/work/frame.png)"
    );
    assert_eq!(
        refused(FileError::SearchDenied),
        "PermissionDenied: FileSystem.stat (/work/frame.png)"
    );
    assert_eq!(
        refused(FileError::PermissionDenied),
        "PermissionDenied: FileSystem.open (/work/frame.png)"
    );
    assert_eq!(
        refused(FileError::NotPermitted),
        "Unknown: FileSystem.open (/work/frame.png)"
    );
    assert_eq!(
        refused(FileError::IsDirectory),
        "BadResource: FileSystem.readFile (/work/frame.png)"
    );
    assert_eq!(
        refused(FileError::NotRegularFile),
        "Unknown: FileSystem.readFile (/work/frame.png)"
    );
}
