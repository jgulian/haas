use std::fs;

use tempfile::TempDir;

use super::*;
use crate::{database::EventId, harness::test_support::run_locally};

const PLACE: Place = Place {
    directory: "/work",
    agent_names: &[],
    truncation: Truncation::Tokens(10_000),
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
    let WorkspaceRequest::Shell(shell) = request else {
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
    let WorkspaceRequest::Shell(shell) = request else {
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
            request: WorkspaceRequest::WriteStdin(request),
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
    assert!(
        agents
            .notice(&state(AgentStatus::Errored("boom".into())))
            .is_some()
    );
}

#[test]
fn unsupported_tools_fail_with_a_stable_error() {
    for name in ["exec", "wait", "clock__curr_time", "followup_task"] {
        assert_eq!(
            done(planned(name, json!({}), &Agents::default())),
            format!("{name} is not supported yet")
        );
    }
    let thread_tool = plan("echo", "{}", &PLACE, &Agents::default(), true);
    assert!(matches!(thread_tool, Plan::Thread));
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
