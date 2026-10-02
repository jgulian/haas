use std::path::PathBuf;

use serde_json::{Value, json};

use super::*;
use crate::database::{EventId, ThreadId};
use crate::harness::contract::ToolResult;
use crate::harness::test_support::{
    TestLog, answer, call_result, events, interrupt, items_result, metadata, request_row, requests,
    root, text_result, thread, tool_events, user,
};
use crate::tools::{
    AgentRequest, AgentResponse, AgentSpawn, AgentState, AgentStatus, CommandResult, ToolCall,
    WorkspaceResult,
};

async fn start() -> CodexHarness {
    CodexHarness::start(CodexHarnessConfig {
        binary: std::env::var_os("HAAS_CODEX_BIN")
            .map(PathBuf::from)
            .unwrap_or_else(|| "codex".into()),
        root: root().to_owned(),
    })
    .await
    .expect("Codex starts")
}

fn kinds(entries: &[LogEntry]) -> Vec<&'static str> {
    requests(entries)
        .into_iter()
        .map(|request| match request {
            Request::Model { .. } => "model",
            Request::Workspace(WorkspaceRequest {
                tool: WorkspaceTool::Metadata,
                ..
            }) => "metadata",
            Request::Workspace(_) => "workspace",
            Request::Agent(_) => "agent",
            Request::Client(_) => "tool",
        })
        .collect()
}

fn model_body(entries: &[LogEntry]) -> &Value {
    match requests(entries)[..] {
        [Request::Model { body }] => body,
        _ => panic!("expected one model request, got {:?}", kinds(entries)),
    }
}

/// The input items' types and texts, which is what the model sees.
fn transcript(body: &Value) -> Vec<String> {
    body["input"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| match item["type"].as_str().unwrap() {
            "message" => format!(
                "{}: {}",
                item["role"].as_str().unwrap(),
                item["content"][0]["text"].as_str().unwrap_or_default()
            ),
            "function_call" => format!("call {} {}", item["name"], item["arguments"]),
            "function_call_output" => format!("output {}", item["output"]),
            other => other.to_owned(),
        })
        .collect()
}

#[tokio::test]
#[ignore = "requires the codex CLI (tested with codex-cli 0.159.0); set HAAS_CODEX_BIN to choose one"]
async fn real_codex_freezes_during_model_and_tool_calls() {
    let harness = start().await;
    let thread = thread();
    let mut log = TestLog::default();
    let mut session = log.open(&harness, &thread).await.unwrap();

    let responses = log.deliver(|| vec![user("Echo hello")]);
    let out = harness.advance(&mut session, responses).await.unwrap();
    assert_eq!(kinds(&out), ["metadata"]);
    let ids = log.commit(out);

    let responses = log.deliver(|| {
        vec![answer(
            ids[0],
            Response::Workspace(WorkspaceResult::Metadata(metadata())),
        )]
    });
    let out = harness.advance(&mut session, responses).await.unwrap();
    let body = model_body(&out);
    let tools: Vec<&str> = body["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    // A model outside Codex's catalog gets its fallback tools, without `apply_patch`, then the
    // thread's own.
    assert_eq!(
        tools,
        [
            "exec_command",
            "write_stdin",
            "request_user_input",
            "multi_agent_v1",
            "echo"
        ],
        "{body}"
    );
    // The model name comes from the workspace metadata.
    assert_eq!(body["model"], "gpt-5.1-codex");
    let first = transcript(body);
    assert_eq!(first.len(), 3, "{first:?}");
    assert!(
        first[0].starts_with("developer: Answer briefly."),
        "{first:?}"
    );
    assert!(
        first[1].contains("<cwd>/workspace/project</cwd>"),
        "{first:?}"
    );
    // The date comes from the workspace metadata's time, not this host's clock.
    assert!(
        first[1].contains("<current_date>2026-09-30</current_date>")
            && first[1].contains("<timezone>Etc/UTC</timezone>"),
        "{first:?}"
    );
    assert_eq!(first[2], "user: Echo hello");
    let ids = log.commit(out);

    // A session frozen during a model call rebuilds the same request and takes the logged result.
    harness.freeze(session).await.unwrap();
    let mut session = log.open(&harness, &thread).await.unwrap();
    let responses = log.deliver(|| {
        vec![answer(
            ids[0],
            call_result("r1", &[("call_1", "echo", json!({ "text": "hello" }))]),
        )]
    });
    let out = harness.advance(&mut session, responses).await.unwrap();
    match requests(&out)[..] {
        [Request::Client(ToolCall { name, arguments })] => {
            assert_eq!(name, "echo");
            assert_eq!(arguments, &json!({ "text": "hello" }));
        }
        _ => panic!("expected one tool call, got {:?}", kinds(&out)),
    }
    let ids = log.commit(out);
    harness.freeze(session).await.unwrap();

    // Another app-server continues from the log alone, without a new user message.
    let other = start().await;
    let mut session = log.open(&other, &thread).await.unwrap();
    let responses = log.deliver(|| {
        vec![answer(
            ids[0],
            Response::Client(ToolResult::Output("hello".into())),
        )]
    });
    let out = other.advance(&mut session, responses).await.unwrap();
    let second = transcript(model_body(&out));
    assert_eq!(second[..3], first[..3]);
    assert_eq!(
        second[3..],
        [
            r#"call "echo" "{\"text\":\"hello\"}""#.to_owned(),
            r#"output "hello""#.to_owned(),
        ]
    );
    let ids = log.commit(out);

    let responses = log.deliver(|| vec![answer(ids[0], text_result("r2", "Done."))]);
    let out = other.advance(&mut session, responses).await.unwrap();
    assert!(requests(&out).is_empty(), "{:?}", kinds(&out));
    let finished = events(&out);
    assert!(finished.iter().any(|event| matches!(
        event,
        Event::ContentUpdated { text, .. } if text == "Done."
    )));
    assert!(matches!(
        finished.last(),
        Some(Event::TurnFinished {
            outcome: TurnOutcome::Completed
        })
    ));
    log.commit(out);

    // The next turn needs no metadata and sees the whole conversation once.
    let responses = log.deliver(|| vec![user("Again")]);
    let out = other.advance(&mut session, responses).await.unwrap();
    assert!(matches!(events(&out).first(), Some(Event::TurnStarted)));
    let third = transcript(model_body(&out));
    assert_eq!(third[..5], second[..]);
    assert_eq!(
        third[5..],
        ["assistant: Done.".to_owned(), "user: Again".to_owned()]
    );
    log.commit(out);
    other.freeze(session).await.unwrap();
}

#[tokio::test]
#[ignore = "requires the codex CLI (tested with codex-cli 0.159.0); set HAAS_CODEX_BIN to choose one"]
async fn real_codex_reopens_after_a_rollback() {
    let harness = start().await;
    let thread = thread();
    let mut log = TestLog::default();
    let mut session = log.open(&harness, &thread).await.unwrap();

    let responses = log.deliver(|| vec![user("Echo hello")]);
    let out = harness.advance(&mut session, responses).await.unwrap();
    let ids = log.commit(out);
    let responses = log.deliver(|| {
        vec![answer(
            ids[0],
            Response::Workspace(WorkspaceResult::Metadata(metadata())),
        )]
    });
    let out = harness.advance(&mut session, responses).await.unwrap();
    let ids = log.commit(out);
    let responses = log.deliver(|| {
        vec![answer(
            ids[0],
            call_result("r1", &[("call_1", "echo", json!({ "text": "hello" }))]),
        )]
    });
    let out = harness.advance(&mut session, responses).await.unwrap();
    let tool = log.commit(out)[0];

    // The session moves on from a speculative result before the rollback.
    let speculative = log.next_id();
    let responses = log.deliver(|| {
        vec![answer(
            tool,
            Response::Client(ToolResult::Output("speculative".into())),
        )]
    });
    let out = harness.advance(&mut session, responses).await.unwrap();
    let before = transcript(model_body(&out));
    assert_eq!(before.last().unwrap(), r#"output "speculative""#);
    log.commit(out);

    // The rollback deletes that result and everything after it, and the harness manager
    // drops its session. The reopened session must not keep any of the deleted history.
    log.rollback(speculative);
    drop(session);
    let mut session = log.open(&harness, &thread).await.unwrap();
    let responses = log.deliver(|| {
        vec![answer(
            tool,
            Response::Client(ToolResult::Output("replacement".into())),
        )]
    });
    let out = harness.advance(&mut session, responses).await.unwrap();
    let body = model_body(&out);
    let after = transcript(body);
    assert_eq!(after[..after.len() - 1], before[..before.len() - 1]);
    assert_eq!(after.last().unwrap(), r#"output "replacement""#);
    assert!(!body.to_string().contains("speculative"), "{body}");
    let ids = log.commit(out);

    let responses = log.deliver(|| vec![answer(ids[0], text_result("r2", "Done."))]);
    let out = harness.advance(&mut session, responses).await.unwrap();
    assert!(matches!(
        events(&out).last(),
        Some(Event::TurnFinished {
            outcome: TurnOutcome::Completed
        })
    ));
    log.commit(out);
    harness.freeze(session).await.unwrap();
}

#[tokio::test]
#[ignore = "requires the codex CLI (tested with codex-cli 0.159.0); set HAAS_CODEX_BIN to choose one"]
async fn real_codex_answers_native_tools_through_haas() {
    let harness = start().await;
    let thread = ThreadConfiguration {
        model: "gpt-5.5".into(),
        ..thread()
    };
    let mut log = TestLog::default();
    let mut session = log.open(&harness, &thread).await.unwrap();
    let responses = log.deliver(|| vec![user("Work")]);
    let out = harness.advance(&mut session, responses).await.unwrap();
    let ids = log.commit(out);
    let responses = log.deliver(|| {
        vec![answer(
            ids[0],
            Response::Workspace(WorkspaceResult::Metadata(metadata())),
        )]
    });
    let out = harness.advance(&mut session, responses).await.unwrap();
    let ids = log.commit(out);

    let marker = std::env::temp_dir().join(format!("haas-codex-{}", uuid::Uuid::new_v4()));
    let command = json!({ "cmd": format!("touch {}", marker.display()) }).to_string();
    let patch = "*** Begin Patch\n*** Add File: a.txt\n+a\n*** End Patch";
    let result = items_result(
        "r1",
        vec![
            json!({ "type": "function_call", "id": "fc_1", "call_id": "call_exec", "name": "exec_command", "arguments": command, "status": "completed" }),
            json!({ "type": "custom_tool_call", "id": "ctc_1", "call_id": "call_patch", "name": "apply_patch", "input": patch, "status": "completed" }),
            json!({ "type": "function_call", "id": "fc_2", "call_id": "call_spawn", "name": "spawn_agent", "namespace": "multi_agent_v1", "arguments": r#"{"message":"Find it"}"#, "status": "completed" }),
        ],
    );
    let responses = log.deliver(|| vec![answer(ids[0], result.clone())]);
    let out = harness.advance(&mut session, responses).await.unwrap();
    match requests(&out)[..] {
        [
            Request::Workspace(WorkspaceRequest {
                tool: WorkspaceTool::Shell(exec),
                ..
            }),
            Request::Workspace(WorkspaceRequest {
                tool: WorkspaceTool::Shell(apply),
                ..
            }),
            Request::Agent(AgentRequest::Spawn(spawn)),
        ] => {
            assert_eq!(
                exec.argv[1..],
                ["-lc".to_owned(), format!("touch {}", marker.display())]
            );
            assert_eq!(exec.yield_time_ms, Some(10_000));
            assert_eq!(apply.argv[..2], ["python3", "-c"]);
            assert_eq!(
                serde_json::from_str::<Value>(apply.stdin.as_deref().unwrap()).unwrap(),
                json!({ "patch": patch, "cwd": "/workspace/project" })
            );
            assert_eq!(spawn.prompt, "Find it");
        }
        _ => panic!(
            "expected two workspace calls and a spawn, got {:?}",
            kinds(&out)
        ),
    }
    // Codex never ran the command itself.
    assert!(!marker.exists());
    // Clients see each call as the model made it, and the output of the one answered at once.
    let started = |call_id: &str, tool: &str, arguments: Value| Event::ToolStarted {
        call_id: call_id.into(),
        tool: tool.into(),
        arguments,
    };
    assert_eq!(
        tool_events(&out),
        [
            &started(
                "call_exec",
                "exec_command",
                serde_json::from_str(&command).unwrap()
            ),
            &started("call_patch", "apply_patch", json!(patch)),
            &started("call_spawn", "spawn_agent", json!({ "message": "Find it" })),
        ]
    );
    let ids = log.commit(out);

    // A session reopened from the log formats the answers the same way.
    harness.freeze(session).await.unwrap();
    let mut session = log.open(&harness, &thread).await.unwrap();
    let ran = |output: &str| {
        Response::Workspace(WorkspaceResult::Command(CommandResult {
            output: output.into(),
            exit_code: Some(0),
            session_id: None,
            timed_out: false,
            wall_time_ms: 20,
        }))
    };
    let applied = json!({
        "exit_code": 0,
        "output": "Success. Updated the following files:\nA a.txt\n",
        "duration_ms": 2.5,
    });
    let responses = log.deliver(|| {
        vec![
            answer(ids[0], ran("done\n")),
            answer(ids[1], ran(&applied.to_string())),
            answer(
                ids[2],
                Response::Agent(AgentResponse::Spawned {
                    thread: ThreadId(12),
                }),
            ),
        ]
    });
    let out = harness.advance(&mut session, responses).await.unwrap();
    let finished = tool_events(&out);
    let body = model_body(&out);
    let input = body["input"].as_array().unwrap();
    let output = |call_id: &str| -> (String, String) {
        let item = input
            .iter()
            .find(|item| {
                item["call_id"] == call_id
                    && item["type"] != "function_call"
                    && item["type"] != "custom_tool_call"
            })
            .unwrap_or_else(|| panic!("no output for {call_id}: {body}"));
        (
            item["type"].as_str().unwrap().to_owned(),
            item["output"].as_str().unwrap().to_owned(),
        )
    };
    let (kind, exec) = output("call_exec");
    assert_eq!(kind, "function_call_output");
    // Clients see each answer exactly as the model does.
    let finished_with = |call_id: &str| Event::ToolFinished {
        call_id: call_id.into(),
        output: output(call_id).1,
        is_error: false,
    };
    assert_eq!(
        finished,
        [
            &finished_with("call_exec"),
            &finished_with("call_patch"),
            &finished_with("call_spawn")
        ]
    );
    assert!(exec.starts_with("Chunk ID: "), "{exec}");
    assert!(
        exec.ends_with("\nWall time: 0.0200 seconds\nProcess exited with code 0\nOriginal token count: 2\nOutput:\ndone\n"),
        "{exec}"
    );
    assert_eq!(
        output("call_patch"),
        (
            "custom_tool_call_output".to_owned(),
            "Exit code: 0\nWall time: 0 seconds\nOutput:\nSuccess. Updated the following files:\n\
             A a.txt\n"
                .to_owned()
        )
    );
    let (_, spawned) = output("call_spawn");
    assert!(
        spawned.starts_with(r#"{"agent_id":"12","nickname":""#),
        "{spawned}"
    );
    let ids = log.commit(out);

    let responses = log.deliver(|| vec![answer(ids[0], text_result("r2", "Started."))]);
    let out = harness.advance(&mut session, responses).await.unwrap();
    assert!(matches!(
        events(&out).last(),
        Some(Event::TurnFinished {
            outcome: TurnOutcome::Completed
        })
    ));
    log.commit(out);

    // The child's final status reaches the parent as Codex's notification, once.
    let finished = AgentState {
        thread: ThreadId(12),
        name: None,
        status: AgentStatus::Completed(Some("Found.".into())),
    };
    let notice = || LogEntry::Response {
        response: Response::Agent(AgentResponse::Notify(finished.clone())),
        responds_to: None,
    };
    let responses = log.deliver(|| vec![notice(), notice(), user("Next")]);
    let out = harness.advance(&mut session, responses).await.unwrap();
    let texts = transcript(model_body(&out));
    let notification = "user: <subagent_notification>\n{\"agent_path\":\"12\",\"status\":{\"completed\":\"Found.\"}}\n</subagent_notification>";
    assert_eq!(
        texts.iter().filter(|text| *text == notification).count(),
        1,
        "{texts:?}"
    );
    assert_eq!(texts.last().unwrap(), "user: Next");
    log.commit(out);
    harness.freeze(session).await.unwrap();
}

#[tokio::test]
#[ignore = "requires the codex CLI (tested with codex-cli 0.159.0); set HAAS_CODEX_BIN to choose one"]
async fn real_codex_runs_parallel_calls_interrupts_and_failures() {
    let harness = start().await;
    let thread = thread();
    let mut log = TestLog::default();
    let mut session = log.open(&harness, &thread).await.unwrap();
    let responses = log.deliver(|| vec![user("Delegate and echo")]);
    let out = harness.advance(&mut session, responses).await.unwrap();
    let ids = log.commit(out);
    let responses = log.deliver(|| {
        vec![answer(
            ids[0],
            Response::Workspace(WorkspaceResult::Metadata(metadata())),
        )]
    });
    let out = harness.advance(&mut session, responses).await.unwrap();
    let ids = log.commit(out);

    let responses = log.deliver(|| {
        vec![answer(
            ids[0],
            call_result(
                "r1",
                &[
                    ("call_a", "echo", json!({ "text": "a" })),
                    ("call_b", "echo", json!({ "text": "b" })),
                ],
            ),
        )]
    });
    let out = harness.advance(&mut session, responses).await.unwrap();
    assert_eq!(kinds(&out), ["tool", "tool"]);
    let ids = log.commit(out);

    // The kept session learned both requests' IDs from the commit, so results in any order land
    // on the right calls.
    let responses = log.deliver(|| {
        vec![
            answer(ids[1], Response::Client(ToolResult::Output("b".into()))),
            answer(ids[0], Response::Client(ToolResult::Output("a".into()))),
        ]
    });
    let out = harness.advance(&mut session, responses).await.unwrap();
    let body = transcript(model_body(&out));
    assert_eq!(body[body.len() - 2..], [r#"output "a""#, r#"output "b""#]);
    log.commit(out);

    // An interrupt during the model call ends the turn as Codex does: the model sees what it was
    // sent, then Codex's `<turn_aborted>` message.
    let responses = log.deliver(|| vec![interrupt()]);
    let out = harness.advance(&mut session, responses).await.unwrap();
    assert!(requests(&out).is_empty());
    assert!(matches!(
        events(&out).last(),
        Some(Event::TurnFinished {
            outcome: TurnOutcome::Interrupted { .. }
        })
    ));
    log.commit(out);
    harness.freeze(session).await.unwrap();

    let mut session = log.open(&harness, &thread).await.unwrap();
    let responses = log.deliver(|| vec![user("Again")]);
    let out = harness.advance(&mut session, responses).await.unwrap();
    let again = transcript(model_body(&out));
    assert_eq!(again[..again.len() - 2], body[..]);
    assert!(
        again[again.len() - 2].starts_with("user: <turn_aborted>"),
        "{again:?}"
    );
    assert_eq!(again.last().unwrap(), "user: Again");
    let ids = log.commit(out);

    // A failed model call fails the turn.
    let responses = log.deliver(|| {
        vec![answer(ids[0], Response::Model {
                events: vec![json!({
                    "type": "response.failed",
                    "sequence_number": 0,
                    "response": { "id": "r3", "error": { "code": "server_error", "message": "Overloaded" } },
                })],
            })]
    });
    let out = harness.advance(&mut session, responses).await.unwrap();
    assert!(
        matches!(
            events(&out).last(),
            Some(Event::TurnFinished {
                outcome: TurnOutcome::Failed { .. }
            })
        ),
        "{:?}",
        events(&out)
    );
    log.commit(out);
    harness.freeze(session).await.unwrap();
}

#[tokio::test]
#[ignore = "requires the codex CLI (tested with codex-cli 0.159.0); set HAAS_CODEX_BIN to choose one"]
async fn real_codex_offers_classic_tools_to_a_catalog_model() {
    let harness = start().await;
    let thread = ThreadConfiguration {
        model: "gpt-6-sol".into(),
        ..thread()
    };
    let mut log = TestLog::default();
    let mut session = log.open(&harness, &thread).await.unwrap();
    let responses = log.deliver(|| vec![user("Hi")]);
    let out = harness.advance(&mut session, responses).await.unwrap();
    let ids = log.commit(out);
    let responses = log.deliver(|| {
        vec![answer(
            ids[0],
            Response::Workspace(WorkspaceResult::Metadata(metadata())),
        )]
    });
    let out = harness.advance(&mut session, responses).await.unwrap();
    let body = model_body(&out);
    // Code mode would put one JavaScript `exec` tool in an `additional_tools` input item.
    assert!(
        body["input"]
            .as_array()
            .unwrap()
            .iter()
            .all(|item| item["type"] != "additional_tools"),
        "{body}"
    );
    let tools: Vec<String> = body["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| match &tool["tools"] {
            Value::Array(nested) => nested
                .iter()
                .map(|inner| {
                    format!(
                        "{}.{}",
                        tool["name"].as_str().unwrap(),
                        inner["name"].as_str().unwrap()
                    )
                })
                .collect::<Vec<_>>()
                .join(","),
            _ => tool["name"].as_str().unwrap_or("?").to_owned(),
        })
        .collect();
    // Codex's native classic tools, then the thread's own.
    assert_eq!(
        tools,
        [
            "exec_command",
            "write_stdin",
            "request_user_input",
            "request_user_input_async",
            "apply_patch",
            "multi_agent_v1.close_agent,multi_agent_v1.resume_agent,multi_agent_v1.send_input,\
             multi_agent_v1.spawn_agent,multi_agent_v1.wait_agent",
            "echo",
        ],
        "{body}"
    );
    harness.freeze(session).await.unwrap();
}

#[test]
fn a_full_fork_copies_through_the_last_finished_turn_without_abandoned_requests() {
    let row = |id: i64, entry: LogEntry| LogRow {
        id: EventId(id),
        entry,
    };
    let log = |id: i64, event: Event| {
        row(
            id,
            LogEntry::Log {
                event: Some(event),
                native: None,
            },
        )
    };
    let lookup = Request::Client(ToolCall {
        name: "lookup".into(),
        arguments: json!({}),
    });
    let history = vec![
        row(1, user("Find it")),
        log(2, Event::TurnStarted),
        request_row(3, json!("call_1"), lookup),
        request_row(4, Value::Null, Request::Model { body: json!({}) }),
        row(5, answer(EventId(4), text_result("r1", "Found it."))),
        log(
            6,
            Event::TurnFinished {
                outcome: TurnOutcome::Completed,
            },
        ),
        row(7, user("Look again")),
        log(8, Event::TurnStarted),
        request_row(
            9,
            json!("call_2"),
            Request::Agent(AgentRequest::Spawn(AgentSpawn {
                prompt: "Help".into(),
                name: None,
                agent_type: None,
                fork: Fork::All,
                model: None,
                reasoning_effort: None,
            })),
        ),
    ];

    let forked = CodexHarness::fork(&history, Fork::All).unwrap();
    let ids: Vec<_> = forked.iter().map(|row| row.id.0).collect();
    assert_eq!(ids, [1, 2, 4, 5, 6]);
    assert_eq!(CodexHarness::fork(&history, Fork::None), Some(Vec::new()));
    assert_eq!(CodexHarness::fork(&history, Fork::Turns(1)), None);
}
