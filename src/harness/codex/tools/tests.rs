use std::{fs, os::unix::fs::PermissionsExt};

use tempfile::TempDir;

use super::*;
use crate::{database::EventId, harness::test_support::run_locally};

const PLACE: Place = Place {
    directory: "/work",
    agent_names: &[],
    truncation: Truncation::Tokens(10_000),
    images: Images::Original,
};

fn planned(name: &str, arguments: Value, agents: &Agents) -> Plan {
    plan(name, &arguments.to_string(), &PLACE, agents, false)
}

fn done(plan: Plan) -> String {
    match plan {
        Plan::Done(output) => output,
        _ => panic!("expected an immediate answer"),
    }
}

fn command(output: &str, exit_code: Option<i32>, session_id: Option<u64>) -> CommandResult {
    CommandResult {
        output: output.into(),
        exit_code,
        session_id,
        timed_out: false,
        wall_time_ms: 1234,
    }
}

#[test]
fn exec_command_runs_the_shell_in_the_workspace() {
    let arguments =
        json!({ "cmd": "ls", "workdir": "sub/../dir", "yield_time_ms": 60_000, "tty": true });
    let Plan::Workspace { request, context } =
        planned("exec_command", arguments, &Agents::default())
    else {
        panic!("exec_command is a workspace call");
    };
    let WorkspaceTool::Shell(shell) = request else {
        panic!("exec_command runs a shell");
    };
    assert_eq!(shell.argv, ["/bin/bash", "-lc", "ls"]);
    assert_eq!(shell.workdir, "/work/dir");
    assert!(shell.tty);
    assert_eq!(shell.yield_time_ms, Some(30_000));
    assert_eq!(shell.timeout_ms, None);
    assert_eq!(context["chunk_id"].as_str().unwrap().len(), 6);

    let login = json!({ "cmd": "ls", "login": false, "shell": "/bin/zsh" });
    let Plan::Workspace { request, .. } = planned("exec_command", login, &Agents::default()) else {
        panic!("exec_command is a workspace call");
    };
    let WorkspaceTool::Shell(shell) = request else {
        panic!("exec_command runs a shell");
    };
    assert_eq!(shell.argv, ["/bin/zsh", "-c", "ls"]);
}

#[test]
fn exec_command_refuses_escalation_under_the_never_policy() {
    for permissions in ["require_escalated", "with_additional_permissions"] {
        let arguments = json!({ "cmd": "ls", "sandbox_permissions": permissions });
        assert_eq!(
            done(planned("exec_command", arguments, &Agents::default())),
            "approval policy is Never; reject command — you cannot ask for escalated \
             permissions if the approval policy is Never"
        );
    }
    let justified = json!({ "cmd": "ls", "justification": "why" });
    assert!(
        done(planned("exec_command", justified, &Agents::default()))
            .starts_with("`justification` requires")
    );
    assert_eq!(
        done(planned("exec_command", json!({}), &Agents::default())),
        "failed to parse function arguments: missing field `cmd` at line 1 column 2"
    );
}

#[test]
fn write_stdin_clamps_its_wait_like_codex() {
    let wait = |arguments: Value| match planned("write_stdin", arguments, &Agents::default()) {
        Plan::Workspace {
            request: WorkspaceTool::WriteStdin(request),
            ..
        } => request.yield_time_ms,
        _ => panic!("write_stdin is a workspace call"),
    };
    assert_eq!(wait(json!({ "session_id": 3, "chars": "y\n" })), 250);
    assert_eq!(
        wait(json!({ "session_id": 3, "chars": "y\n", "yield_time_ms": 90_000 })),
        30_000
    );
    assert_eq!(wait(json!({ "session_id": 3 })), 5_000);
    assert_eq!(
        wait(json!({ "session_id": 3, "yield_time_ms": 900_000 })),
        300_000
    );
}

#[test]
fn command_output_has_codexs_header() {
    let context = json!({
        "chunk_id": "abc123",
        "max_output_tokens": null,
        "truncation_policy": { "mode": "tokens", "limit": 10_000 },
    });
    assert_eq!(
        finish_workspace("exec_command", &context, Ok(command("hi\n", Some(0), None))),
        "Chunk ID: abc123\nWall time: 1.2340 seconds\nProcess exited with code 0\nOriginal token \
         count: 1\nOutput:\nhi\n"
    );
    assert_eq!(
        finish_workspace("write_stdin", &context, Ok(command("", None, Some(7)))),
        "Chunk ID: abc123\nWall time: 1.2340 seconds\nProcess running with session ID 7\nOriginal \
         token count: 0\nOutput:\n"
    );
    assert_eq!(
        finish_workspace("write_stdin", &context, Err("unknown session 7".into())),
        "write_stdin failed: unknown session 7"
    );
}

#[test]
fn long_command_output_is_truncated_like_codex() {
    let context = json!({
        "chunk_id": "abc123",
        "max_output_tokens": 100,
        "truncation_policy": { "mode": "tokens", "limit": 10_000 },
    });
    let output = "line\n".repeat(1000);
    let text = finish_workspace(
        "exec_command",
        &context,
        Ok(command(&output, Some(0), None)),
    );
    let body = text.split_once("\nOutput:\n").unwrap().1;
    assert!(text.contains("\nOriginal token count: 1250\n"), "{text}");
    assert!(
        body.starts_with("Warning: truncated output (original token count: 1250)\nTotal output lines: 1000\n\nline\n"),
        "{body}"
    );
    assert!(body.contains("tokens truncated"), "{body}");
    assert!(body.len() < 600, "{}", body.len());

    // Past Codex's 1 MiB buffer, the middle is dropped before truncation.
    let huge = "y".repeat(OUTPUT_MAX_BYTES + 10);
    let text = finish_workspace("exec_command", &context, Ok(command(&huge, Some(0), None)));
    assert!(
        text.contains("... 10 bytes omitted ..."),
        "{}",
        &text[..300]
    );
}

#[test]
fn questions_follow_codexs_default_mode_and_async_replies() {
    assert_eq!(
        done(planned(
            "request_user_input",
            json!({ "questions": [] }),
            &Agents::default()
        )),
        "request_user_input is unavailable in Default mode"
    );
    let arguments = json!({ "questions": [{ "title": "Who?", "options": ["Customers", "Staff"] }, { "title": "Why?" }] });
    assert!(matches!(
        planned("request_user_input_async", arguments, &Agents::default()),
        Plan::Question
    ));
    let empty = json!({ "questions": [{ "title": " " }] });
    assert_eq!(
        done(planned(
            "request_user_input_async",
            empty,
            &Agents::default()
        )),
        "question titles must not be empty"
    );
}

#[test]
fn v1_agent_tools_map_to_agent_requests_and_back() {
    let mut agents = Agents::default();
    let names = ["Euclid".to_owned(), "Hypatia".to_owned()];
    let place = Place {
        agent_names: &names,
        ..PLACE
    };
    let arguments = json!({ "message": "Find it", "fork_context": true }).to_string();
    let Plan::Agent { request, context } = plan("spawn_agent", &arguments, &place, &agents, false)
    else {
        panic!("spawn_agent is an agent request");
    };
    let AgentRequest::Spawn(spawn) = request else {
        panic!("spawn_agent spawns");
    };
    assert_eq!((spawn.prompt.as_str(), spawn.fork), ("Find it", Fork::All));
    let spawned = AgentResponse::Spawned {
        thread: ThreadId(12),
    };
    agents.record("spawn_agent", &context, &spawned);
    let AgentStep::Output(output) = finish_agent("spawn_agent", &context, spawned) else {
        panic!("spawn_agent answers at once");
    };
    let nickname = context["nickname"].as_str().unwrap();
    assert!(names.iter().any(|name| name == nickname));
    assert_eq!(
        output,
        json!({ "agent_id": "12", "nickname": nickname }).to_string()
    );

    assert_eq!(
        done(planned(
            "send_input",
            json!({ "target": "13", "message": "x" }),
            &agents
        )),
        "agent with id 13 not found"
    );
    let Plan::Agent { request, context } = planned(
        "send_input",
        json!({ "target": "12", "message": "more", "interrupt": true }),
        &agents,
    ) else {
        panic!("send_input is an agent request");
    };
    assert!(matches!(
        request,
        AgentRequest::Interact {
            input: AgentInput::Interrupt,
            ..
        }
    ));
    let interrupted = AgentResponse::Interacted {
        previous: AgentStatus::Running,
        message: None,
    };
    let AgentStep::Next { request, context } = finish_agent("send_input", &context, interrupted)
    else {
        panic!("the message follows the interrupt");
    };
    assert!(matches!(
        request,
        AgentRequest::Interact {
            input: AgentInput::Message {
                start_turn: true,
                ..
            },
            ..
        }
    ));
    let sent = AgentResponse::Interacted {
        previous: AgentStatus::Interrupted,
        message: Some(EventId(40)),
    };
    let AgentStep::Output(output) = finish_agent("send_input", &context, sent) else {
        panic!("the message answers the call");
    };
    assert_eq!(output, r#"{"submission_id":"40"}"#);

    assert_eq!(
        done(planned("wait_agent", json!({ "targets": ["99"] }), &agents)),
        r#"{"status":{"99":"not_found"},"timed_out":false}"#
    );
    let Plan::Agent { request, context } = planned(
        "wait_agent",
        json!({ "targets": ["12"], "timeout_ms": 5 }),
        &agents,
    ) else {
        panic!("wait_agent is an agent request");
    };
    assert_eq!(
        request,
        AgentRequest::Wait {
            threads: vec![ThreadId(12)],
            timeout_ms: Some(10_000),
        }
    );
    let waited = AgentResponse::Waited {
        updates: vec![AgentState {
            thread: ThreadId(12),
            name: None,
            status: AgentStatus::Completed(Some("Done.".into())),
        }],
        timed_out: false,
    };
    let AgentStep::Output(output) = finish_agent("wait_agent", &context, waited) else {
        panic!("wait_agent answers");
    };
    assert_eq!(
        output,
        r#"{"status":{"12":{"completed":"Done."}},"timed_out":false}"#
    );

    let Plan::Agent { context, .. } = planned("close_agent", json!({ "target": "12" }), &agents)
    else {
        panic!("close_agent is an agent request");
    };
    let closed = AgentResponse::Interacted {
        previous: AgentStatus::Closed,
        message: None,
    };
    let AgentStep::Output(output) = finish_agent("close_agent", &context, closed) else {
        panic!("close_agent answers");
    };
    assert_eq!(output, r#"{"previous_status":"shutdown"}"#);
}

#[test]
fn a_child_notifies_its_parent_once_per_spawn_or_resume() {
    let mut agents = Agents::default();
    let context = json!({ "nickname": "Euclid" });
    agents.record(
        "spawn_agent",
        &context,
        &AgentResponse::Spawned {
            thread: ThreadId(12),
        },
    );
    let state = |status| AgentState {
        thread: ThreadId(12),
        name: None,
        status,
    };
    assert_eq!(agents.notice(&state(AgentStatus::Running)), None);
    let notice = agents
        .notice(&state(AgentStatus::Completed(Some("hi".into()))))
        .unwrap();
    assert_eq!(
        notice,
        user_message(
            "<subagent_notification>\n{\"agent_path\":\"12\",\"status\":{\"completed\":\"hi\"}}\n</subagent_notification>"
        )
    );
    assert_eq!(agents.notice(&state(AgentStatus::Completed(None))), None);

    let resumed = AgentResponse::Interacted {
        previous: AgentStatus::Closed,
        message: None,
    };
    agents.record("resume_agent", &json!({ "thread": 12 }), &resumed);
    assert_eq!(
        agents.notice(&state(AgentStatus::Errored("boom".into()))),
        Some(user_message(
            "<subagent_notification>\n{\"agent_path\":\"12\",\"status\":{\"errored\":\"boom\"}}\n</subagent_notification>"
        ))
    );
}

#[test]
fn unsupported_tools_fail_with_a_stable_error() {
    for name in ["create_goal", "get_goal", "update_goal"] {
        assert_eq!(
            done(planned(name, json!({}), &Agents::default())),
            format!("{name} is not supported by HaaS")
        );
    }
    let thread_tool = plan("echo", "{}", &PLACE, &Agents::default(), true);
    assert!(matches!(thread_tool, Plan::Thread));
}

#[test]
fn namespaces_keep_tools_of_the_same_name_apart() {
    assert_eq!(qualified(None, "spawn_agent"), "spawn_agent");
    assert_eq!(
        qualified(Some("multi_agent_v1"), "spawn_agent"),
        "spawn_agent"
    );
    assert_eq!(
        qualified(Some("collaboration"), "spawn_agent"),
        "collaboration.spawn_agent"
    );
}

#[test]
fn sleep_ends_at_its_duration_as_codex_reports_it() {
    let Plan::Sleep { duration_ms } = planned(
        "clock.sleep",
        json!({ "duration_ms": 1500 }),
        &Agents::default(),
    ) else {
        panic!("a valid sleep waits");
    };
    assert_eq!(duration_ms, 1500);
    assert_eq!(sleep_deadline(r#"{"duration_ms":1500}"#, 1000), Some(2500));
    assert_eq!(
        done(planned(
            "clock.sleep",
            json!({ "duration_ms": 0 }),
            &Agents::default()
        )),
        "duration_ms must be between 1 and 43200000"
    );
    assert_eq!(
        sleep_output(1000, 2500, false),
        "Wall time: 1.5000 seconds\nSleep completed."
    );
    assert_eq!(
        sleep_output(1000, 1200, true),
        "Wall time: 0.2000 seconds\nSleep interrupted by new input."
    );
}

fn nested(name: &str, namespace: Option<&str>, kind: CodeModeToolKind) -> NestedTool {
    NestedTool {
        name: name.into(),
        tool: name.into(),
        namespace: namespace.map(str::to_owned),
        global_name: name.into(),
        description: String::new(),
        kind,
    }
}

#[test]
fn nested_calls_take_script_arguments_and_reject_bad_ones() {
    let exec = nested("exec_command", None, CodeModeToolKind::Function);
    let Ok(NestedPlan::Workspace { request, context }) =
        plan_nested(&exec, Some(&json!({ "cmd": "ls" })), &PLACE, false)
    else {
        panic!("exec_command is a workspace call");
    };
    assert!(matches!(request, WorkspaceTool::Shell(_)));
    assert!(context["max_output_tokens"].is_null());
    assert_eq!(
        plan_nested(&exec, Some(&json!("ls")), &PLACE, false).err(),
        Some("tool `exec_command` expects a JSON object for arguments".to_owned())
    );
    assert_eq!(
        plan_nested(&exec, None, &PLACE, false).err(),
        Some(
            "failed to parse function arguments: missing field `cmd` at line 1 column 2".to_owned()
        )
    );
    let patch = nested("apply_patch", None, CodeModeToolKind::Freeform);
    assert_eq!(
        plan_nested(&patch, Some(&json!({})), &PLACE, false).err(),
        Some("tool `apply_patch` expects a string input".to_owned())
    );
    let goal = nested("create_goal", None, CodeModeToolKind::Function);
    assert_eq!(
        plan_nested(&goal, None, &PLACE, false).err(),
        Some("create_goal is not supported by HaaS".to_owned())
    );
    let thread = nested("echo", None, CodeModeToolKind::Function);
    let Ok(NestedPlan::Thread(call)) =
        plan_nested(&thread, Some(&json!({ "text": "hi" })), &PLACE, true)
    else {
        panic!("a thread tool goes to the client");
    };
    assert_eq!(call.arguments, json!({ "text": "hi" }));
}

#[test]
fn the_clock_reads_the_workspace_clock() {
    let clock = nested("curr_time", Some("clock"), CodeModeToolKind::Function);
    let Ok(NestedPlan::Workspace { request, .. }) = plan_nested(&clock, None, &PLACE, false) else {
        panic!("the clock asks the workspace");
    };
    assert_eq!(request, WorkspaceTool::Clock);
    let time = DateTime::from_timestamp_millis(1_700_000_000_000).unwrap();
    assert_eq!(
        current_time(time),
        r#"{"current_time":"2023-11-14 22:13:20 UTC"}"#
    );
}

#[test]
fn nested_command_results_are_codex_code_mode_json() {
    let context = json!({ "chunk_id": "abc123", "max_output_tokens": null });
    assert_eq!(
        finish_nested_workspace("exec_command", &context, Ok(command("hi\n", Some(0), None))),
        Ok(r#"{"chunk_id":"abc123","wall_time_seconds":1.234,"exit_code":0,"original_token_count":1,"output":"hi\n"}"#.to_owned())
    );
    let running =
        finish_nested_workspace("write_stdin", &json!({}), Ok(command("", None, Some(7))));
    assert_eq!(
        running,
        Ok(
            r#"{"wall_time_seconds":1.234,"session_id":7,"original_token_count":0,"output":""}"#
                .to_owned()
        )
    );
    let limited = json!({ "max_output_tokens": 1 });
    let long = "word ".repeat(200);
    let truncated =
        finish_nested_workspace("exec_command", &limited, Ok(command(&long, Some(0), None)))
            .unwrap();
    let truncated: Value = serde_json::from_str(&truncated).unwrap();
    assert!(
        truncated["output"]
            .as_str()
            .unwrap()
            .starts_with("Warning: truncated output")
    );
    assert_eq!(
        finish_nested_workspace("exec_command", &context, Err("gone".into())),
        Err("exec_command failed: gone".to_owned())
    );
}

/// Apply `patch` in `dir` the way the harness does, as a custom tool call's input.
fn apply_patch_in(dir: &TempDir, patch: &str) -> String {
    let directory = dir.path().to_string_lossy().into_owned();
    let place = Place {
        directory: &directory,
        ..PLACE
    };
    let Plan::Workspace { request, context } =
        plan("apply_patch", patch, &place, &Agents::default(), false)
    else {
        panic!("apply_patch is a workspace call");
    };
    finish_workspace("apply_patch", &context, Ok(run_locally(&request)))
}

#[test]
fn apply_patch_applies_every_hunk_and_reports_like_codex() {
    let dir = TempDir::new().unwrap();
    fs::write(dir.path().join("a.txt"), "one\ntwo\nthree\n").unwrap();
    fs::write(dir.path().join("old.txt"), "keep\n").unwrap();
    fs::write(dir.path().join("gone.txt"), "bye\n").unwrap();
    let patch = "*** Begin Patch\n\
                 *** Add File: dir/new.txt\n+hello\n\
                 *** Update File: a.txt\n@@\n one\n-two\n+2\n three\n\
                 *** Update File: old.txt\n*** Move to: moved.txt\n@@\n-keep\n+kept\n\
                 *** Delete File: gone.txt\n\
                 *** End Patch";
    let output = apply_patch_in(&dir, patch);
    assert_eq!(
        output,
        "Exit code: 0\nWall time: 0 seconds\nOutput:\nSuccess. Updated the following files:\n\
         A dir/new.txt\nM a.txt\nM moved.txt\nD gone.txt\n"
    );
    let read = |name: &str| fs::read_to_string(dir.path().join(name)).unwrap();
    assert_eq!(read("dir/new.txt"), "hello\n");
    assert_eq!(read("a.txt"), "one\n2\nthree\n");
    assert_eq!(read("moved.txt"), "kept\n");
    assert!(!dir.path().join("old.txt").exists());
    assert!(!dir.path().join("gone.txt").exists());
}

#[test]
fn apply_patch_rejects_a_patch_before_touching_any_file() {
    let dir = TempDir::new().unwrap();
    fs::write(dir.path().join("a.txt"), "one\n").unwrap();
    let missing = "*** Begin Patch\n*** Add File: b.txt\n+b\n\
                   *** Update File: a.txt\n@@\n-zero\n+0\n*** End Patch";
    let path = dir.path().join("a.txt");
    assert_eq!(
        apply_patch_in(&dir, missing),
        format!(
            "apply_patch verification failed: Failed to find expected lines in {}:\nzero",
            path.display()
        )
    );
    assert!(!dir.path().join("b.txt").exists());
    assert_eq!(
        apply_patch_in(&dir, "*** Update File: a.txt"),
        "apply_patch verification failed: invalid patch: The first line of the patch must be \
         '*** Begin Patch'"
    );
    assert_eq!(
        apply_patch_in(
            &dir,
            "*** Begin Patch\n*** Update File: a.txt\n*** End Patch"
        ),
        "apply_patch verification failed: invalid hunk at line 2, Update file hunk for path \
         'a.txt' is empty"
    );
    let gone = dir.path().join("gone.txt");
    assert_eq!(
        apply_patch_in(
            &dir,
            "*** Begin Patch\n*** Delete File: gone.txt\n*** End Patch"
        ),
        format!(
            "apply_patch verification failed: Failed to read {}: No such file or directory \
             (os error 2)",
            gone.display()
        )
    );
}

#[test]
fn an_apply_patch_rejection_words_its_os_error_as_rust_does_here() {
    // The guest's musl words this "Symbolic link loop"; Codex prints the host's wording.
    let answer =
        json!({ "error": "apply_patch verification failed: Failed to read /a", "os_error": 40 });
    assert_eq!(
        rejection(&answer).unwrap(),
        "apply_patch verification failed: Failed to read /a: Too many levels of symbolic links \
         (os error 40)"
    );
    assert_eq!(
        rejection(&json!({ "error": "apply_patch verification failed: no hunks" })).unwrap(),
        "apply_patch verification failed: no hunks"
    );
    assert_eq!(rejection(&json!({ "exit_code": 0 })), None);
}

#[test]
fn apply_patch_reports_parents_it_cannot_create_as_codex_does() {
    let dir = TempDir::new().unwrap();
    let locked = dir.path().join("locked");
    fs::create_dir(&locked).unwrap();
    fs::set_permissions(&locked, fs::Permissions::from_mode(0o555)).unwrap();
    let output = apply_patch_in(
        &dir,
        "*** Begin Patch\n*** Add File: locked/sub/new.txt\n+hello\n*** End Patch",
    );
    fs::set_permissions(&locked, fs::Permissions::from_mode(0o755)).unwrap();
    // Permissions don't bind root, so the tests must run as another user.
    assert!(
        !dir.path().join("locked/sub").exists(),
        "the tests run as root"
    );
    assert!(
        output.ends_with(&format!(
            "Failed to create parent directories for {}\n",
            locked.join("sub/new.txt").display()
        )),
        "{output}"
    );
}

#[test]
fn apply_patch_matches_lines_as_loosely_as_codex() {
    let dir = TempDir::new().unwrap();
    fs::write(
        dir.path().join("a.txt"),
        "fn main() {\n    let s = \u{201c}hi\u{201d};  \n}\n",
    )
    .unwrap();
    let patch = "<<'EOF'\n*** Begin Patch\n*** Update File: a.txt\n@@ fn main() {\n\
                 -let s = \"hi\";\n+    let s = \"hello\";\n*** End Patch\nEOF";
    assert!(
        apply_patch_in(&dir, patch)
            .ends_with("Output:\nSuccess. Updated the following files:\nM a.txt\n")
    );
    assert_eq!(
        fs::read_to_string(dir.path().join("a.txt")).unwrap(),
        "fn main() {\n    let s = \"hello\";\n}\n"
    );
}

fn spawned(agents: &mut Agents, task_name: &str, thread: i64) {
    let Plan::Agent { context, .. } = planned(
        "collaboration.spawn_agent",
        json!({ "task_name": task_name, "message": "Go" }),
        agents,
    ) else {
        panic!("a v2 spawn is an agent request");
    };
    agents.record(
        "collaboration.spawn_agent",
        &context,
        &AgentResponse::Spawned {
            thread: ThreadId(thread),
        },
    );
}

#[test]
fn v2_spawn_names_the_child_by_its_canonical_path() {
    let agents = Agents::default();
    let arguments = json!({
        "task_name": "explorer", "message": "Look around", "agent_type": " worker ",
        "model": "gpt-5.6-sol", "reasoning_effort": "high",
    });
    let Plan::Agent { request, context } = planned("collaboration.spawn_agent", arguments, &agents)
    else {
        panic!("a v2 spawn is an agent request");
    };
    assert_eq!(
        request,
        AgentRequest::Spawn(AgentSpawn {
            prompt: "Look around".into(),
            name: Some("/root/explorer".into()),
            agent_type: Some("worker".into()),
            fork: Fork::All,
            model: Some("gpt-5.6-sol".into()),
            reasoning_effort: Some("high".into()),
        })
    );
    let answer = AgentResponse::Spawned {
        thread: ThreadId(12),
    };
    let AgentStep::Output(output) = finish_agent("collaboration.spawn_agent", &context, answer)
    else {
        panic!("a spawn answers at once");
    };
    assert_eq!(output, r#"{"task_name":"/root/explorer"}"#);

    let none = json!({ "task_name": "solo", "message": "Go", "fork_turns": "None" });
    let Plan::Agent {
        request: AgentRequest::Spawn(spawn),
        ..
    } = planned("collaboration.spawn_agent", none, &agents)
    else {
        panic!("a v2 spawn is an agent request");
    };
    assert_eq!(spawn.fork, Fork::None);

    // A child's own children extend its path.
    let mut child = Agents::default();
    child.set_path(Some("/root/explorer"));
    let Plan::Agent { context, .. } = planned(
        "collaboration.spawn_agent",
        json!({ "task_name": "deeper", "message": "Go" }),
        &child,
    ) else {
        panic!("a v2 spawn is an agent request");
    };
    assert_eq!(context["path"], "/root/explorer/deeper");
}

#[test]
fn v2_spawn_rejects_what_codex_and_haas_reject() {
    let mut agents = Agents::default();
    spawned(&mut agents, "explorer", 12);
    let rejected =
        |arguments: Value| done(planned("collaboration.spawn_agent", arguments, &agents));
    assert_eq!(
        rejected(json!({ "task_name": "a", "message": "Go", "fork_context": true })),
        "fork_context is not supported in MultiAgentV2; use fork_turns instead"
    );
    assert_eq!(
        rejected(json!({ "task_name": "a", "message": "Go", "fork_turns": "0" })),
        "fork_turns must be `none`, `all`, or a positive integer string"
    );
    assert_eq!(
        rejected(json!({ "task_name": "a", "message": "Go", "fork_turns": "3" })),
        "collaboration.spawn_agent with a fork_turns count is not supported by HaaS"
    );
    assert_eq!(
        rejected(json!({ "task_name": "a", "message": "  " })),
        "Empty message can't be sent to an agent"
    );
    assert_eq!(
        rejected(json!({ "task_name": "Bad", "message": "Go" })),
        "agent_name must use only lowercase letters, digits, and underscores"
    );
    assert_eq!(
        rejected(json!({ "task_name": "root", "message": "Go" })),
        "agent_name `root` is reserved"
    );
    assert_eq!(
        rejected(json!({ "task_name": "explorer", "message": "Go" })),
        "agent path `/root/explorer` already exists"
    );
    assert!(
        rejected(json!({ "task_name": "a", "message": "Go", "extra": 1 }))
            .starts_with("failed to parse function arguments: unknown field `extra`")
    );
}

#[test]
fn v2_messages_reach_children_by_relative_or_canonical_path() {
    let mut agents = Agents::default();
    spawned(&mut agents, "explorer", 12);
    for (name, start_turn) in [
        ("collaboration.send_message", false),
        ("collaboration.followup_task", true),
    ] {
        for target in ["explorer", "/root/explorer"] {
            let Plan::Agent { request, context } = planned(
                name,
                json!({ "target": target, "message": "More" }),
                &agents,
            ) else {
                panic!("a v2 message is an agent request");
            };
            assert_eq!(
                request,
                AgentRequest::Interact {
                    thread: ThreadId(12),
                    input: AgentInput::Message {
                        text: "More".into(),
                        start_turn,
                    },
                }
            );
            let answer = AgentResponse::Interacted {
                previous: AgentStatus::Running,
                message: Some(EventId(5)),
            };
            let AgentStep::Output(output) = finish_agent(name, &context, answer) else {
                panic!("a message answers at once");
            };
            assert_eq!(output, "");
        }
    }
    let Plan::Agent { request, context } = planned(
        "collaboration.interrupt_agent",
        json!({ "target": "explorer" }),
        &agents,
    ) else {
        panic!("a v2 interrupt is an agent request");
    };
    assert_eq!(
        request,
        AgentRequest::Interact {
            thread: ThreadId(12),
            input: AgentInput::Interrupt,
        }
    );
    let answer = AgentResponse::Interacted {
        previous: AgentStatus::Completed(Some("done".into())),
        message: None,
    };
    let AgentStep::Output(output) = finish_agent("collaboration.interrupt_agent", &context, answer)
    else {
        panic!("an interrupt answers at once");
    };
    assert_eq!(output, r#"{"previous_status":{"completed":"done"}}"#);
}

#[test]
fn v2_targets_outside_the_callers_children_fail_clearly() {
    let mut agents = Agents::default();
    spawned(&mut agents, "explorer", 12);
    let message = |target: &str| {
        done(planned(
            "collaboration.send_message",
            json!({ "target": target, "message": "Hi" }),
            &agents,
        ))
    };
    assert_eq!(message("ghost"), "live agent path `/root/ghost` not found");
    assert_eq!(
        message("/root"),
        "agent `/root` is not a child of `/root`; HaaS lets an agent address only its own children"
    );
    assert_eq!(
        message("explorer/grandchild"),
        "agent `/root/explorer/grandchild` is not a child of `/root`; HaaS lets an agent address \
         only its own children"
    );
    assert_eq!(
        message("Bad!"),
        "agent_name must use only lowercase letters, digits, and underscores"
    );
    assert_eq!(
        done(planned(
            "collaboration.send_message",
            json!({ "target": "explorer", "message": "" }),
            &agents,
        )),
        "Empty message can't be sent to an agent"
    );

    let mut child = Agents::default();
    child.set_path(Some("/root/explorer"));
    assert_eq!(
        done(planned(
            "collaboration.interrupt_agent",
            json!({ "target": "/root/sibling" }),
            &child,
        )),
        "agent `/root/sibling` is not a child of `/root/explorer`; HaaS lets an agent address \
         only its own children"
    );
}

#[test]
fn v2_list_names_children_by_path_under_the_prefix() {
    let agents = Agents::default();
    let state = |thread: i64, name: Option<&str>, status: AgentStatus| AgentState {
        thread: ThreadId(thread),
        name: name.map(str::to_owned),
        status,
    };
    let listed = || AgentResponse::Listed {
        agents: vec![
            state(14, Some("/root/writer"), AgentStatus::Running),
            state(12, Some("/root/explorer"), AgentStatus::Closed),
            state(13, Some("Ada"), AgentStatus::Interrupted),
            state(
                15,
                Some("/root/explorer/deeper"),
                AgentStatus::Completed(None),
            ),
        ],
    };
    let Plan::Agent { request, context } = planned("collaboration.list_agents", json!({}), &agents)
    else {
        panic!("a v2 list is an agent request");
    };
    assert_eq!(request, AgentRequest::List);
    let AgentStep::Output(all) = finish_agent("collaboration.list_agents", &context, listed())
    else {
        panic!("a list answers at once");
    };
    assert_eq!(
        all,
        json!({ "agents": [
            { "agent_name": "13", "agent_status": "interrupted" },
            { "agent_name": "/root/explorer", "agent_status": "shutdown" },
            { "agent_name": "/root/explorer/deeper", "agent_status": { "completed": null } },
            { "agent_name": "/root/writer", "agent_status": "running" },
        ] })
        .to_string()
    );
    let Plan::Agent { context, .. } = planned(
        "collaboration.list_agents",
        json!({ "path_prefix": "explorer" }),
        &agents,
    ) else {
        panic!("a v2 list is an agent request");
    };
    let AgentStep::Output(under) = finish_agent("collaboration.list_agents", &context, listed())
    else {
        panic!("a list answers at once");
    };
    let names: Vec<String> = serde_json::from_str::<Value>(&under).unwrap()["agents"]
        .as_array()
        .unwrap()
        .iter()
        .map(|agent| agent["agent_name"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(names, ["/root/explorer", "/root/explorer/deeper"]);
}

#[test]
fn v2_wait_clamps_its_timeout_and_waits_for_active_children() {
    let mut agents = Agents::default();
    spawned(&mut agents, "explorer", 12);
    spawned(&mut agents, "writer", 13);
    // A child whose turn ended is no longer waited for.
    agents.notice(&AgentState {
        thread: ThreadId(13),
        name: Some("/root/writer".into()),
        status: AgentStatus::Completed(None),
    });
    let wait = |arguments: Value| planned("collaboration.wait_agent", arguments, &agents);
    let Plan::Agent { request, context } = wait(json!({})) else {
        panic!("a v2 wait is an agent request");
    };
    assert_eq!(
        request,
        AgentRequest::Wait {
            threads: vec![ThreadId(12)],
            timeout_ms: Some(30_000),
        }
    );
    assert_eq!(
        wait_result(&context, WaitOutcome::Activity),
        r#"{"message":"Wait completed.","timed_out":false}"#
    );
    let Plan::Agent { request, context } = wait(json!({ "timeout_ms": 5_000 })) else {
        panic!("a v2 wait is an agent request");
    };
    assert!(matches!(
        request,
        AgentRequest::Wait {
            timeout_ms: Some(10_000),
            ..
        }
    ));
    let timed_out = AgentResponse::Waited {
        updates: Vec::new(),
        timed_out: true,
    };
    let AgentStep::Output(output) = finish_agent("collaboration.wait_agent", &context, timed_out)
    else {
        panic!("a wait answers at once");
    };
    assert_eq!(
        output,
        json!({
            "message": "Wait timed out.\n\nRequested timeout of 5000ms was clamped to the minimum of 10000ms.",
            "timed_out": true,
        })
        .to_string()
    );
    assert_eq!(
        wait_result(&context, WaitOutcome::Steered),
        json!({
            "message": "Wait interrupted by new input.\n\nRequested timeout of 5000ms was clamped to the minimum of 10000ms.",
            "timed_out": false,
        })
        .to_string()
    );
    assert_eq!(
        done(wait(json!({ "timeout_ms": 3_600_001 }))),
        "timeout_ms must be at most 3600000"
    );
}

#[test]
fn v2_children_report_to_the_parents_mailbox() {
    let mut agents = Agents::default();
    spawned(&mut agents, "explorer", 12);
    let notice = |agents: &mut Agents, status: AgentStatus| {
        agents.notice(&AgentState {
            thread: ThreadId(12),
            name: Some("/root/explorer".into()),
            status,
        })
    };
    assert_eq!(notice(&mut agents, AgentStatus::Running), None);
    assert_eq!(
        notice(
            &mut agents,
            AgentStatus::Completed(Some("Found it.".into()))
        ),
        Some(json!({
            "type": "agent_message", "author": "/root/explorer", "recipient": "/root",
            "content": [{
                "type": "input_text",
                "text": "Message Type: FINAL_ANSWER\nTask name: /root\nSender: /root/explorer\nPayload:\nFound it.",
            }],
        }))
    );
    let errored = notice(&mut agents, AgentStatus::Errored("boom".into())).unwrap();
    assert_eq!(
        errored["content"][0]["text"],
        "Message Type: FINAL_ANSWER\nTask name: /root\nSender: /root/explorer\nPayload:\n\
         Agent errored: boom\n\nThis agent's turn failed. If you still need this agent, use the \
         available collaboration tools to give it another task."
    );
    let closed = notice(&mut agents, AgentStatus::Closed).unwrap();
    assert!(
        closed["content"][0]["text"]
            .as_str()
            .unwrap()
            .ends_with("Payload:\nAgent shut down.")
    );
}

fn image(url: &str) -> Result<Image, &'static str> {
    Ok(Image {
        mime: "image/png".into(),
        url: url.into(),
    })
}

#[test]
fn view_image_reads_the_file_into_the_file_store() {
    let Plan::Workspace { request, context } = planned(
        "view_image",
        json!({ "path": "out/../frame.png" }),
        &Agents::default(),
    ) else {
        panic!("view_image is a workspace call");
    };

    assert_eq!(
        request,
        WorkspaceTool::ReadFile {
            path: "/work/frame.png".into()
        }
    );
    assert_eq!(image_mode(&context), PromptImageMode::HIGH_DETAIL);
    assert_eq!(
        view_image_output(&context, image("data:image/png;base64,AA")).unwrap(),
        json!([{ "type": "input_image", "image_url": "data:image/png;base64,AA", "detail": "high" }])
    );
    assert_eq!(
        view_image_result(&context, image("data:image/png;base64,AA")).unwrap(),
        r#"{"detail":"high","image_url":"data:image/png;base64,AA"}"#
    );
    assert_eq!(
        view_image_output(&context, Err(crate::harness::image::INVALID)).unwrap_err(),
        crate::harness::image::INVALID
    );
}

#[test]
fn a_refused_view_image_is_worded_as_codex_words_it() {
    let context = json!({ "path": "/work/frame.png", "detail": "high" });
    let refused = |refused| refused_image(&context, refused);

    assert_eq!(
        refused(FileError::Missing),
        "unable to locate image at `/work/frame.png`: No such file or directory (os error 2)"
    );
    assert_eq!(
        refused(FileError::NotDirectory),
        "unable to locate image at `/work/frame.png`: Not a directory (os error 20)"
    );
    assert_eq!(
        refused(FileError::SymlinkLoop),
        "unable to locate image at `/work/frame.png`: Too many levels of symbolic links (os error \
         40)"
    );
    assert_eq!(
        refused(FileError::NameTooLong),
        "unable to locate image at `/work/frame.png`: File name too long (os error 36)"
    );
    assert_eq!(
        refused(FileError::SearchDenied),
        "unable to locate image at `/work/frame.png`: Permission denied (os error 13)"
    );
    assert_eq!(
        refused(FileError::IsDirectory),
        "image path `/work/frame.png` is not a file"
    );
    assert_eq!(
        refused(FileError::NotRegularFile),
        "image path `/work/frame.png` is not a file"
    );
    assert_eq!(
        refused(FileError::PermissionDenied),
        "unable to read image at `/work/frame.png`: Permission denied (os error 13)"
    );
    assert_eq!(
        refused(FileError::NotPermitted),
        "unable to read image at `/work/frame.png`: Operation not permitted (os error 1)"
    );
    assert_eq!(oversized_image(&context, MAX_READ_FILE_BYTES), None);
    assert_eq!(
        oversized_image(&context, MAX_READ_FILE_BYTES + 1).unwrap(),
        "unable to read image at `/work/frame.png`: file is too large to read: limit is \
         536870912 bytes"
    );
}

#[test]
fn view_image_detail_follows_the_models_catalog_entry() {
    let original = json!({ "path": "/a.png", "detail": "original" });
    let detail = |images: Images| {
        let place = Place { images, ..PLACE };
        match plan(
            "view_image",
            &original.to_string(),
            &place,
            &Agents::default(),
            false,
        ) {
            Plan::Workspace { context, .. } => context["detail"].clone(),
            _ => panic!("view_image is a workspace call"),
        }
    };

    assert_eq!(detail(Images::Original), json!("original"));
    assert_eq!(detail(Images::High), json!("high"));
    assert_eq!(
        done(planned(
            "view_image",
            json!({ "path": "/a.png", "detail": "low" }),
            &Agents::default()
        )),
        "view_image.detail only supports `high` or `original`; omit `detail` for default high \
         resized behavior, got `low`"
    );
    let unsupported = Place {
        images: Images::Unsupported,
        ..PLACE
    };
    assert_eq!(
        done(plan(
            "view_image",
            "{}",
            &unsupported,
            &Agents::default(),
            false
        )),
        "view_image is not allowed because you do not support image inputs"
    );
}

#[test]
fn images_come_from_the_catalog_with_codexs_fallback() {
    assert_eq!(Images::of(None), Images::High);
    let text_only = json!({ "input_modalities": ["text"] });
    assert_eq!(Images::of(Some(&text_only)), Images::Unsupported);
    let original =
        json!({ "input_modalities": ["text", "image"], "supports_image_detail_original": true });
    assert_eq!(Images::of(Some(&original)), Images::Original);
}
