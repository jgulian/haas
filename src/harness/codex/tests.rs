use std::path::PathBuf;

use bytes::Bytes;
use serde_json::{Value, json};

use self::state::Call;
use super::*;
use crate::database::{EventId, ModelCaller, ThreadId};
use crate::harness::contract::ToolResult;
use crate::harness::test_support::{
    TestLog, TestStore, answer, call_result, events, interrupt, items_result, request_row,
    requests, root, text_result, thread, tool_events, user, workspace_answer,
};
use crate::tools::{
    AgentRequest, AgentResponse, AgentSpawn, AgentState, AgentStatus, CommandResult, ToolCall,
    WorkspaceResult, WorkspaceTool,
};

async fn start() -> CodexHarness {
    start_with(&TestStore::new()).await
}

async fn start_with(store: &TestStore) -> CodexHarness {
    CodexHarness::start(CodexHarnessConfig {
        binary: std::env::var_os("HAAS_CODEX_BIN").map(PathBuf::from),
        root: root().to_owned(),
        file_store: store.store.clone(),
        auth: None,
        model_url: String::new(),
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
            Request::Workspace(WorkspaceRequest {
                tool: WorkspaceTool::Clock,
                ..
            }) => "clock",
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
#[ignore = "requires the pinned codex-cli that bun run setup fetches into .haas/codex/bin; HAAS_CODEX_BIN overrides it"]
async fn real_codex_freezes_during_model_and_tool_calls() {
    let harness = start().await;
    let thread = thread();
    let mut log = TestLog::default();
    let mut session = log.open(&harness, &thread).await.unwrap();

    let responses = log.deliver(|| vec![user("Echo hello")]);
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    // The first turn asks for the workspace's metadata and clock together.
    assert_eq!(kinds(&out), ["metadata", "clock"]);
    log.commit(out);

    let responses = log.answer_turn();
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    let body = model_body(&out);
    let tools: Vec<&str> = body["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    // A model outside Codex's catalog gets its fallback tools, without `apply_patch`, then the
    // thread's own; the goal tools are never offered (`release`).
    assert_eq!(
        tools,
        [
            "exec_command",
            "write_stdin",
            "request_user_input",
            "view_image",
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
    // The date comes from the workspace's clock, not this host's.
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
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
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
    let out = other
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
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
    let out = other
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    assert!(requests(&out).is_empty(), "{:?}", kinds(&out));
    let finished = events(&out);
    assert!(finished.iter().any(|event| matches!(
        event,
        Event::Content { text, .. } if text == "Done."
    )));
    assert!(matches!(
        finished.last(),
        Some(Event::TurnFinished {
            outcome: TurnOutcome::Completed
        })
    ));
    log.commit(out);

    // The next turn asks only for the clock, is dated by it, and sees the whole conversation
    // once.
    let responses = log.deliver(|| vec![user("Again")]);
    let out = other
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    assert_eq!(kinds(&out), ["clock"]);
    let ids = log.commit(out);
    let responses = log.deliver(|| {
        let time = "2026-10-01T09:00:00Z".parse().unwrap();
        vec![answer(
            ids[0],
            workspace_answer(WorkspaceResult::Clock(time)),
        )]
    });
    let out = other
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    assert!(matches!(events(&out).first(), Some(Event::TurnStarted)));
    let third = transcript(model_body(&out));
    // Only the environment context's date differs from the last request.
    let redated = second[1].replace("2026-09-30", "2026-10-01");
    assert_eq!(third[1], redated);
    assert_ne!(third[1], second[1]);
    assert_eq!(third[..1], second[..1]);
    assert_eq!(third[2..5], second[2..]);
    assert_eq!(
        third[5..],
        ["assistant: Done.".to_owned(), "user: Again".to_owned()]
    );
    log.commit(out);
    other.freeze(session).await.unwrap();
}

#[tokio::test]
#[ignore = "requires the pinned codex-cli that bun run setup fetches into .haas/codex/bin; HAAS_CODEX_BIN overrides it"]
async fn real_codex_signs_and_holds_again_the_model_calls_its_thread_makes_itself() {
    let directory = tempfile::TempDir::new().unwrap();
    let auth = directory.path().join("auth.json");
    std::fs::write(
        &auth,
        json!({ "OPENAI_API_KEY": "sk-haas-test" }).to_string(),
    )
    .unwrap();
    let harness = CodexHarness::start(CodexHarnessConfig {
        binary: std::env::var_os("HAAS_CODEX_BIN").map(PathBuf::from),
        root: root().to_owned(),
        file_store: TestStore::new().store,
        auth: Some(auth),
        model_url: "https://models.example/v1".into(),
    })
    .await
    .expect("Codex starts");
    let thread = ThreadConfiguration {
        model_calls: ModelCaller::Harness,
        ..thread()
    };
    let mut log = TestLog::default();
    let mut session = log.open(&harness, &thread).await.unwrap();
    let responses = log.deliver(|| vec![user("Say hi")]);
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    log.commit(out);
    let responses = log.answer_turn();
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    assert_eq!(kinds(&out), ["model"]);
    let ids = log.commit(out);

    // Codex signs the call with its login, as it would for its own provider.
    let call = harness
        .native_call(&session)
        .expect("the session holds the call");
    assert_eq!(call.url, "https://models.example/v1/responses");
    assert_eq!(call.headers["authorization"], "Bearer sk-haas-test");

    // Reopened from the log, the session has Codex ask again, and holds that call without
    // logging another request.
    harness.freeze(session).await.unwrap();
    let mut session = log.open(&harness, &thread).await.unwrap();
    assert!(harness.native_call(&session).is_none());
    let out = harness
        .advance(&mut session, Vec::new())
        .await
        .unwrap()
        .entries;
    assert!(requests(&out).is_empty(), "{out:?}");
    let call = harness.native_call(&session).expect("Codex asked again");
    assert_eq!(call.headers["authorization"], "Bearer sk-haas-test");
    log.commit(out);

    let responses = log.deliver(|| vec![answer(ids[0], text_result("r1", "Hi."))]);
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    assert!(matches!(
        out.last(),
        Some(LogEntry::Log {
            event: Some(Event::TurnFinished {
                outcome: TurnOutcome::Completed
            }),
            ..
        })
    ));
    assert!(harness.native_call(&session).is_none());
    harness.freeze(session).await.unwrap();
}

#[tokio::test]
#[ignore = "requires the pinned codex-cli that bun run setup fetches into .haas/codex/bin; HAAS_CODEX_BIN overrides it"]
async fn real_codex_reopens_after_a_rollback() {
    let harness = start().await;
    let thread = thread();
    let mut log = TestLog::default();
    let mut session = log.open(&harness, &thread).await.unwrap();

    let responses = log.deliver(|| vec![user("Echo hello")]);
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    assert_eq!(kinds(&out), ["metadata", "clock"]);
    log.commit(out);
    let responses = log.answer_turn();
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    let ids = log.commit(out);
    let responses = log.deliver(|| {
        vec![answer(
            ids[0],
            call_result("r1", &[("call_1", "echo", json!({ "text": "hello" }))]),
        )]
    });
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    let tool = log.commit(out)[0];

    // The session moves on from a speculative result before the rollback.
    let speculative = log.next_id();
    let responses = log.deliver(|| {
        vec![answer(
            tool,
            Response::Client(ToolResult::Output("speculative".into())),
        )]
    });
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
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
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    let body = model_body(&out);
    let after = transcript(body);
    assert_eq!(after[..after.len() - 1], before[..before.len() - 1]);
    assert_eq!(after.last().unwrap(), r#"output "replacement""#);
    assert!(!body.to_string().contains("speculative"), "{body}");
    let ids = log.commit(out);

    let responses = log.deliver(|| vec![answer(ids[0], text_result("r2", "Done."))]);
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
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
#[ignore = "requires the pinned codex-cli that bun run setup fetches into .haas/codex/bin; HAAS_CODEX_BIN overrides it"]
async fn real_codex_answers_native_tools_through_haas() {
    let harness = start().await;
    let thread = ThreadConfiguration {
        model: "gpt-5.5".into(),
        ..thread()
    };
    let mut log = TestLog::default();
    let mut session = log.open(&harness, &thread).await.unwrap();
    let responses = log.deliver(|| vec![user("Work")]);
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    assert_eq!(kinds(&out), ["metadata", "clock"]);
    log.commit(out);
    let responses = log.answer_turn();
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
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
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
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
        workspace_answer(WorkspaceResult::Command(CommandResult {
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
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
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
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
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
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    log.commit(out);
    let responses = log.answer_turn();
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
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
#[ignore = "requires the pinned codex-cli that bun run setup fetches into .haas/codex/bin; HAAS_CODEX_BIN overrides it"]
async fn real_codex_runs_parallel_calls_interrupts_and_failures() {
    let harness = start().await;
    let thread = thread();
    let mut log = TestLog::default();
    let mut session = log.open(&harness, &thread).await.unwrap();
    let responses = log.deliver(|| vec![user("Delegate and echo")]);
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    assert_eq!(kinds(&out), ["metadata", "clock"]);
    log.commit(out);
    let responses = log.answer_turn();
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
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
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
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
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    let body = transcript(model_body(&out));
    assert_eq!(body[body.len() - 2..], [r#"output "a""#, r#"output "b""#]);
    log.commit(out);

    // An interrupt during the model call ends the turn as Codex does: the model sees what it was
    // sent, then Codex's `<turn_aborted>` message.
    let responses = log.deliver(|| vec![interrupt()]);
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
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
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    log.commit(out);
    let responses = log.answer_turn();
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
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
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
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
#[ignore = "requires the pinned codex-cli that bun run setup fetches into .haas/codex/bin; HAAS_CODEX_BIN overrides it"]
async fn real_codex_offers_native_code_mode_tools_to_a_catalog_model() {
    let harness = start().await;
    let thread = ThreadConfiguration {
        model: "gpt-6-sol".into(),
        ..thread()
    };
    let mut log = TestLog::default();
    let mut session = log.open(&harness, &thread).await.unwrap();
    let responses = log.deliver(|| vec![user("Hi")]);
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    assert_eq!(kinds(&out), ["metadata", "clock"]);
    log.commit(out);
    let responses = log.answer_turn();
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    let body = model_body(&out);
    // Code mode puts its tools in an `additional_tools` input item.
    let namespaces = body["input"][0]["tools"]
        .as_array()
        .expect("additional tools");
    let mut offered = Vec::new();
    let mut nested = Vec::new();
    for namespace in namespaces {
        for tool in namespace["tools"].as_array().unwrap() {
            let name = tool["name"].as_str().unwrap();
            offered.push(format!("{}.{name}", namespace["name"].as_str().unwrap()));
            if name == "exec" {
                let description = tool["description"].as_str().unwrap();
                nested = description
                    .lines()
                    .filter_map(|line| line.strip_prefix("### `")?.split('`').next())
                    .map(str::to_owned)
                    .collect();
            }
        }
    }
    assert_eq!(
        offered,
        [
            "functions.exec",
            "functions.wait",
            "functions.request_user_input",
            "functions.request_user_input_async",
            "clock.sleep",
            "collaboration.followup_task",
            "collaboration.interrupt_agent",
            "collaboration.list_agents",
            "collaboration.send_message",
            "collaboration.spawn_agent",
            "collaboration.wait_agent",
        ],
        "{body}"
    );
    // The thread's own tools are called from scripts, as Codex offers them.
    assert_eq!(
        nested,
        [
            "apply_patch",
            "echo",
            "exec_command",
            "view_image",
            "write_stdin",
            "clock__curr_time",
        ]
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

#[tokio::test]
#[ignore = "requires the pinned codex-cli that bun run setup fetches into .haas/codex/bin; HAAS_CODEX_BIN overrides it"]
async fn real_codex_runs_exec_scripts_and_resumes_them_from_the_log() {
    let harness = start().await;
    let thread = ThreadConfiguration {
        model: "gpt-5.6-sol".into(),
        ..thread()
    };
    let mut log = TestLog::default();
    let mut session = log.open(&harness, &thread).await.unwrap();
    let responses = log.deliver(|| vec![user("Run a script")]);
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    assert_eq!(kinds(&out), ["metadata", "clock"]);
    log.commit(out);
    let responses = log.answer_turn();
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    // A code-mode model gets Codex's native code-mode tools.
    let offered: Vec<&str> = model_body(&out)["input"][0]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|namespace| namespace["tools"].as_array().into_iter().flatten())
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    assert!(
        offered.contains(&"exec") && offered.contains(&"wait"),
        "{offered:?}"
    );
    let ids = log.commit(out);

    let script = "text(ALL_TOOLS.map((tool) => tool.name).join(','));\n\
                  const result = await tools.exec_command({ cmd: 'echo hi' });\n\
                  text(result.output);";
    let exec = json!({
        "type": "custom_tool_call", "id": "ctc_1", "call_id": "call_exec", "name": "exec",
        "input": script, "status": "completed",
    });
    let responses = log.deliver(|| vec![answer(ids[0], items_result("r1", vec![exec.clone()]))]);
    let advanced = harness.advance(&mut session, responses).await.unwrap();
    // The cell's launch is committed first and runs in the next advance, due at once.
    assert_eq!(advanced.wake_at, Some(0));
    log.commit(advanced.entries);
    let out = harness
        .advance(&mut session, log.deliver(Vec::new))
        .await
        .unwrap()
        .entries;
    match requests(&out)[..] {
        [
            Request::Workspace(WorkspaceRequest {
                tool: WorkspaceTool::Shell(shell),
                ..
            }),
        ] => {
            assert_eq!(shell.argv, ["/bin/bash", "-lc", "echo hi"]);
        }
        _ => panic!("expected the script's command, got {:?}", kinds(&out)),
    }
    let ids = log.commit(out);
    harness.freeze(session).await.unwrap();

    // Another app-server resumes the running script from the log alone.
    let other = start().await;
    let mut session = log.open(&other, &thread).await.unwrap();
    let responses = log.deliver(|| {
        vec![answer(
            ids[0],
            workspace_answer(WorkspaceResult::Command(CommandResult {
                output: "hi\n".into(),
                exit_code: Some(0),
                session_id: None,
                timed_out: false,
                wall_time_ms: 5,
            })),
        )]
    });
    let advanced = other.advance(&mut session, responses).await.unwrap();
    assert_eq!(advanced.wake_at, Some(0));
    log.commit(advanced.entries);
    let out = other
        .advance(&mut session, log.deliver(Vec::new))
        .await
        .unwrap()
        .entries;
    let body = model_body(&out);
    let output = body["input"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["type"] == "custom_tool_call_output")
        .expect("the exec output is in the next request");
    let texts: Vec<&str> = output["output"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["text"].as_str().unwrap())
        .collect();
    assert!(
        texts[0].starts_with("Script completed\nWall time "),
        "{texts:?}"
    );
    let names: Vec<&str> = texts[1].split(',').collect();
    for name in ["apply_patch", "echo", "exec_command", "write_stdin"] {
        assert!(names.contains(&name), "{names:?}");
    }
    assert_eq!(texts[2], "hi\n");
    log.commit(out);
    other.freeze(session).await.unwrap();
}

#[test]
fn new_input_ends_a_v2_wait_and_its_late_answer_is_dropped() {
    let mut session = CodexSession {
        tools: Vec::new(),
        thread_tools: HashSet::new(),
        system_prompt: None,
        model_calls: ModelCaller::Client,
        state: State::default(),
        live: None,
        redrive: None,
    };
    session.state.in_turn = true;
    session.state.calls.push(Call {
        id: "call_wait".into(),
        name: "wait_agent".into(),
        namespace: Some("collaboration".into()),
        custom: false,
        arguments: json!({ "timeout_ms": 5_000 }).to_string(),
        output: None,
        requested_at: 0,
    });
    session.state.contexts.insert(
        "call_wait".into(),
        json!({ "requested_ms": 5_000, "timeout_ms": 10_000 }),
    );
    let mut out = Vec::new();
    session.interrupt_waits(&mut out);
    let steered = json!({
        "message": "Wait interrupted by new input.\n\nRequested timeout of 5000ms was clamped to the minimum of 10000ms.",
        "timed_out": false,
    })
    .to_string();
    assert_eq!(
        session.state.calls[0].output,
        Some(Value::String(steered.clone()))
    );
    assert!(matches!(
        &out[..],
        [LogEntry::Log {
            event: Some(Event::ToolFinished { .. }),
            ..
        }]
    ));

    // The wait's own answer, arriving later, changes nothing.
    let wait = Request::Agent(AgentRequest::Wait {
        threads: Vec::new(),
        timeout_ms: Some(10_000),
    });
    let late = AgentResponse::Waited {
        updates: Vec::new(),
        timed_out: true,
    };
    let next = session
        .state
        .agent_answer(Some((wait, Some(Awaiting::Call("call_wait".into())))), late);
    assert!(next.is_none());
    assert_eq!(session.state.calls[0].output, Some(Value::String(steered)));
    assert!(session.state.log_ended().is_empty());
}

#[tokio::test]
#[ignore = "requires the pinned codex-cli that bun run setup fetches into .haas/codex/bin; HAAS_CODEX_BIN overrides it"]
async fn real_codex_reads_the_clock_again_after_an_interrupt_before_the_turn() {
    let harness = start().await;
    let thread = thread();
    let mut log = TestLog::default();
    let mut session = log.open(&harness, &thread).await.unwrap();
    let responses = log.deliver(|| vec![user("Hi")]);
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    assert_eq!(kinds(&out), ["metadata", "clock"]);
    log.commit(out);

    // The interrupt clears the message before the answers arrive, so no turn starts.
    let responses = log.deliver(|| vec![interrupt()]);
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    log.commit(out);
    let responses = log.answer_turn();
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    assert!(requests(&out).is_empty(), "{:?}", kinds(&out));
    assert!(events(&out).is_empty(), "{:?}", events(&out));
    log.commit(out);

    // The next message reads the clock again instead of using the one read for the cleared
    // message.
    let responses = log.deliver(|| vec![user("Again")]);
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    assert_eq!(kinds(&out), ["clock"]);
    log.commit(out);
    harness.freeze(session).await.unwrap();
}

#[tokio::test]
#[ignore = "requires the pinned codex-cli that bun run setup fetches into .haas/codex/bin; HAAS_CODEX_BIN overrides it"]
async fn real_codex_shows_the_model_an_image_from_the_workspace() {
    let store = TestStore::new();
    let harness = start_with(&store).await;
    let thread = ThreadConfiguration {
        model: "gpt-5.5".into(),
        ..thread()
    };
    let mut log = TestLog::default();
    let mut session = log.open(&harness, &thread).await.unwrap();
    let responses = log.deliver(|| vec![user("Look")]);
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    log.commit(out);
    let responses = log.answer_turn();
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    let ids = log.commit(out);

    // A 1x1 PNG, which fits Codex's limits and so reaches the model byte for byte.
    let png: &[u8] = &[
        0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44,
        0x52, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x06, 0x00, 0x00, 0x00, 0x1f,
        0x15, 0xc4, 0x89, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x44, 0x41, 0x54, 0x78, 0x9c, 0x63, 0xf8,
        0xcf, 0xc0, 0xf0, 0x1f, 0x00, 0x05, 0x00, 0x01, 0xff, 0x89, 0x99, 0x3d, 0x1d, 0x00, 0x00,
        0x00, 0x00, 0x49, 0x45, 0x4e, 0x44, 0xae, 0x42, 0x60, 0x82,
    ];
    let directory = tempfile::tempdir().unwrap();
    let frame = directory.path().join("frame.png");
    std::fs::write(&frame, png).unwrap();
    let arguments = json!({ "path": frame.to_string_lossy() }).to_string();
    let result = items_result(
        "r1",
        vec![
            json!({ "type": "function_call", "id": "fc_1", "call_id": "call_view", "name": "view_image", "arguments": arguments, "status": "completed" }),
        ],
    );
    let responses = log.deliver(|| vec![answer(ids[0], result.clone())]);
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    let read = match requests(&out)[..] {
        [Request::Workspace(WorkspaceRequest { tool, .. })] => tool.clone(),
        _ => panic!("expected one read_file request, got {:?}", kinds(&out)),
    };
    assert_eq!(
        read,
        WorkspaceTool::ReadFile {
            path: frame.to_string_lossy().into_owned()
        }
    );
    let ids = log.commit(out);

    // A session reopened while the read is answered reads the image back from the file store.
    harness.freeze(session).await.unwrap();
    let mut session = log.open(&harness, &thread).await.unwrap();
    let file = store.read_locally(&read).await;
    let responses = log.deliver(|| vec![answer(ids[0], workspace_answer(file.clone()))]);
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    // Codex keeps the image's reference as it is, so the model request carries no image bytes.
    let stored = Image::store(&*store.store, "image/png".into(), Bytes::from_static(png));
    let url = stored.await.unwrap().url;
    assert!(
        tool_events(&out).contains(&&Event::ToolFinished {
            call_id: "call_view".into(),
            output: format!("<image data URL omitted: {} bytes>", url.len()),
            is_error: false,
        }),
        "{:?}",
        tool_events(&out)
    );
    let body = model_body(&out);
    let output = body["input"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["type"] == "function_call_output")
        .unwrap();
    assert_eq!(
        output["output"],
        json!([{ "type": "input_image", "image_url": url, "detail": "high" }]),
        "{body}"
    );
    let ids = log.commit(out);

    // A session reopened from a request that holds the reference keeps it.
    harness.freeze(session).await.unwrap();
    let mut session = log.open(&harness, &thread).await.unwrap();

    // A file that is not an image is the model's mistake.
    let text = directory.path().join("notes.txt");
    std::fs::write(&text, "not an image").unwrap();
    let arguments = json!({ "path": text.to_string_lossy() }).to_string();
    let result = items_result(
        "r2",
        vec![
            json!({ "type": "function_call", "id": "fc_2", "call_id": "call_text", "name": "view_image", "arguments": arguments, "status": "completed" }),
        ],
    );
    let responses = log.deliver(|| vec![answer(ids[0], result.clone())]);
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    let read = match requests(&out)[..] {
        [Request::Workspace(WorkspaceRequest { tool, .. })] => tool.clone(),
        _ => panic!("expected one read_file request, got {:?}", kinds(&out)),
    };
    let ids = log.commit(out);
    let file = store.read_locally(&read).await;
    let responses = log.deliver(|| vec![answer(ids[0], workspace_answer(file.clone()))]);
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    let body = model_body(&out);
    let outputs = body["input"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| item["type"] == "function_call_output")
        .collect::<Vec<_>>();
    // The image's reference comes back through Codex's history unchanged.
    assert_eq!(
        outputs[0]["output"],
        json!([{ "type": "input_image", "image_url": url, "detail": "high" }]),
        "{body}"
    );
    assert_eq!(
        outputs[1]["output"],
        "unable to process image: invalid or unsupported image data"
    );
}

/// `result` with its usage counting `tokens` in all.
fn counting(result: Response, tokens: i64) -> Response {
    let Response::Model { mut events } = result else {
        panic!("a model result");
    };
    let completed = events.last_mut().unwrap();
    completed["response"]["usage"]["total_tokens"] = json!(tokens);
    Response::Model { events }
}

/// The `native` markers among `entries`, by kind.
fn markers(entries: &[LogEntry]) -> Vec<String> {
    entries
        .iter()
        .filter_map(|entry| match entry {
            LogEntry::Log {
                native: Some(native),
                ..
            } => native["kind"].as_str().map(str::to_owned),
            _ => None,
        })
        .collect()
}

/// Answer model request `request` with one `echo` call counting `tokens`, then the call with
/// `text`, and return what the session does next.
async fn echo_step(
    harness: &CodexHarness,
    session: &mut CodexSession,
    log: &mut TestLog,
    request: EventId,
    text: &str,
    tokens: i64,
) -> Vec<LogEntry> {
    let call_id = format!("call_{text}");
    let result = call_result(text, &[(&call_id, "echo", json!({ "text": text }))]);
    let responses = log.deliver(|| vec![answer(request, counting(result.clone(), tokens))]);
    let out = harness.advance(session, responses).await.unwrap().entries;
    let tool = log.commit(out)[0];
    let responses = log.deliver(|| {
        vec![answer(
            tool,
            Response::Client(ToolResult::Output(text.into())),
        )]
    });
    harness.advance(session, responses).await.unwrap().entries
}

#[tokio::test]
#[ignore = "requires the pinned codex-cli that bun run setup fetches into .haas/codex/bin; HAAS_CODEX_BIN overrides it"]
async fn real_codex_compacts_past_the_limit_and_reopens_from_the_summary() {
    let harness = start().await;
    let thread = thread();
    let mut log = TestLog::default();
    let mut session = log.open(&harness, &thread).await.unwrap();
    let responses = log.deliver(|| vec![user("Echo hello")]);
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    log.commit(out);
    let responses = log.answer_turn();
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    let ids = log.commit(out);

    // Under the limit of a model outside the catalog (244,800 tokens), the turn goes on.
    let out = echo_step(&harness, &mut session, &mut log, ids[0], "one", 244_799).await;
    assert_eq!(markers(&out), ["model"]);
    let ids = log.commit(out);

    // At the limit, Codex compacts the history, with the outputs, before the next request.
    let out = echo_step(&harness, &mut session, &mut log, ids[0], "two", 244_800).await;
    assert_eq!(markers(&out), ["compact"]);
    let compaction = transcript(model_body(&out));
    assert_eq!(
        compaction[2..7],
        [
            "user: Echo hello",
            r#"call "echo" "{\"text\":\"one\"}""#,
            r#"output "one""#,
            r#"call "echo" "{\"text\":\"two\"}""#,
            r#"output "two""#,
        ]
    );
    assert!(
        compaction[7].contains("CONTEXT CHECKPOINT COMPACTION"),
        "{compaction:?}"
    );
    let ids = log.commit(out);
    let responses = log.deliver(|| vec![answer(ids[0], text_result("c1", "Echoed one, two."))]);
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    // The summary reaches the model, not the client.
    assert_eq!(markers(&out), ["model"]);
    let compacted = transcript(model_body(&out));
    assert_eq!(compacted.len(), 4, "{compacted:?}");
    assert_eq!(compacted[0], "user: Echo hello");
    assert!(
        compacted[1].ends_with("\nEchoed one, two."),
        "{compacted:?}"
    );
    assert_eq!(compacted[2], "developer: Answer briefly.");
    let ids = log.commit(out);

    // A session reopened from the log continues from the compacted history, and compacts it
    // again past the limit; one reopened while that compaction waits compacts with its result.
    drop(session);
    let mut session = log.open(&harness, &thread).await.unwrap();
    let out = echo_step(&harness, &mut session, &mut log, ids[0], "three", 300_000).await;
    let compaction = transcript(model_body(&out));
    assert_eq!(
        compaction[2..6],
        [
            compacted[0].as_str(),
            compacted[1].as_str(),
            r#"call "echo" "{\"text\":\"three\"}""#,
            r#"output "three""#,
        ]
    );
    let ids = log.commit(out);
    drop(session);
    let mut session = log.open(&harness, &thread).await.unwrap();
    let responses = log.deliver(|| vec![answer(ids[0], text_result("c2", "Echoed three."))]);
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    let compacted = transcript(model_body(&out));
    assert!(
        compacted[compacted.len() - 3].ends_with("\nEchoed three."),
        "{compacted:?}"
    );
    assert!(
        !compacted.iter().any(|item| item.contains("echo")),
        "{compacted:?}"
    );
    let ids = log.commit(out);

    drop(session);
    let mut session = log.open(&harness, &thread).await.unwrap();
    let out = echo_step(&harness, &mut session, &mut log, ids[0], "four", 10).await;
    let after = transcript(model_body(&out));
    assert_eq!(
        after[2..],
        [
            &compacted[..compacted.len() - 2],
            &[
                r#"call "echo" "{\"text\":\"four\"}""#.to_owned(),
                r#"output "four""#.to_owned(),
            ],
        ]
        .concat()[..]
    );
    let ids = log.commit(out);
    let responses = log.deliver(|| vec![answer(ids[0], text_result("r5", "Done."))]);
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    assert!(matches!(
        events(&out).last(),
        Some(Event::TurnFinished {
            outcome: TurnOutcome::Completed
        })
    ));
    log.commit(out);
    harness.freeze(session).await.unwrap();
}
