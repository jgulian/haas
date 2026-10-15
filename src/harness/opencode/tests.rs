use std::collections::HashSet;

use bytes::Bytes;
use serde_json::json;

use super::*;
use crate::database::{ModelCaller, ThreadId};
use crate::harness::contract::LogEntry;
use crate::harness::test_support::{
    TestLog, TestStore, answer, call_result, events, interrupt, repository_path, requests,
    text_result, thread, tool_events, user, workspace_answer,
};
use crate::tools::{
    AgentRequest, AgentResponse, AgentSpawn, AgentState, AgentStatus, CommandResult,
    WorkspaceRequest, WorkspaceResult, WorkspaceTool,
};

async fn start() -> OpenCodeHarness {
    start_with(&TestStore::new()).await
}

async fn start_with(store: &TestStore) -> OpenCodeHarness {
    OpenCodeHarness::start(OpenCodeHarnessConfig {
        binary: repository_path(".haas/bin/opencode"),
        plugin: repository_path(".haas/build/thread.js"),
        context_limit: 100_000,
        output_limit: 4_000,
        file_store: store.store.clone(),
        api_key: None,
        model_url: String::new(),
    })
    .await
    .expect("OpenCode starts")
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

#[tokio::test]
#[ignore = "requires bun run setup: the patched OpenCode and the thread plugin under .haas"]
async fn real_opencode_requests_encrypted_reasoning_only_for_reasoning_models() {
    let harness = start().await;
    for (model, include) in [
        ("gpt-6-luna", Some(json!(["reasoning.encrypted_content"]))),
        ("gpt-4.1", None),
    ] {
        let thread = ThreadConfiguration {
            model: model.into(),
            ..thread()
        };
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
        let body = model_body(&out);

        assert_eq!(body["model"], model);
        assert_eq!(body.get("include").cloned(), include, "{body}");
    }
}

#[tokio::test]
#[ignore = "requires bun run setup: the patched OpenCode and the thread plugin under .haas"]
async fn real_opencode_signs_and_holds_again_the_model_calls_its_thread_makes_itself() {
    let harness = OpenCodeHarness::start(OpenCodeHarnessConfig {
        binary: repository_path(".haas/bin/opencode"),
        plugin: repository_path(".haas/build/thread.js"),
        context_limit: 100_000,
        output_limit: 4_000,
        file_store: TestStore::new().store,
        api_key: Some("sk-haas-test".into()),
        model_url: "https://models.example/v1".into(),
    })
    .await
    .expect("OpenCode starts");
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

    // OpenCode's provider signs the call with its key; the plugin's routing header stays behind.
    let call = harness
        .native_call(&session)
        .expect("the session holds the call");
    assert_eq!(call.url, "https://models.example/v1/responses");
    assert_eq!(call.headers["authorization"], "Bearer sk-haas-test");
    assert!(!call.headers.contains_key(SESSION_HEADER));

    // Reopened from the log, the session has OpenCode ask again, and holds that call without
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
    let call = harness.native_call(&session).expect("OpenCode asked again");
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
#[ignore = "requires bun run setup: the patched OpenCode and the thread plugin under .haas"]
async fn real_opencode_freezes_during_model_and_tool_calls() {
    let harness = start().await;
    let thread = thread();
    let mut log = TestLog::default();
    let mut session = log.open(&harness, &thread).await.unwrap();

    // The first message waits for the workspace's metadata and clock, asked together.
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
    let body = model_body(&out);
    let mut tools: Vec<&str> = body["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    tools.sort();
    // OpenCode's workspace tools for a GPT model, which gets `apply_patch` instead of `edit` and
    // `write`.
    assert_eq!(
        tools,
        [
            "apply_patch",
            "bash",
            "echo",
            "glob",
            "grep",
            "question",
            "read",
            "task",
            "todowrite"
        ],
        "{body}"
    );
    // Nothing from the host user's home, such as their Claude Code skills, reaches the prompt.
    let home = std::env::var("HOME").unwrap();
    assert!(!body.to_string().contains(&home), "{body}");
    // Nor does anything else of this host's, such as the temporary directory OpenCode offers.
    let temp = std::env::temp_dir();
    assert!(!body.to_string().contains(temp.to_str().unwrap()), "{body}");
    // Today's date comes from the workspace's clock, not this host's.
    assert!(
        body.to_string().contains("Today's date: Wed Sep 30 2026"),
        "{body}"
    );
    assert!(
        body.to_string()
            .contains("Working directory: /workspace/project"),
        "{body}"
    );
    // The model name comes from the workspace metadata.
    assert_eq!(body["model"], "gpt-5.1-codex");
    assert!(
        body.to_string()
            .contains("You are powered by the model named gpt-5.1-codex"),
        "{body}"
    );
    let ids = log.commit(out);

    // A session frozen during a model call replays to the start of that step, which asks again.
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

    // Another server resumes the deferred call from the log alone.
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
    let body = model_body(&out);
    let outputs: Vec<&Value> = body["input"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| item["type"] == "function_call_output")
        .collect();
    assert_eq!(outputs.len(), 1, "{body}");
    assert_eq!(outputs[0]["call_id"], "call_1");
    assert_eq!(outputs[0]["output"], "hello");
    let ids = log.commit(out);

    // The harness manager keeps this session, so the result goes to the held call directly.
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

    // The next turn reads the clock again and is dated by it.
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
    let body = model_body(&out);
    assert!(
        body.to_string().contains("Today's date: Thu Oct 01 2026"),
        "{body}"
    );

    // A failed model call fails the turn.
    let ids = log.commit(out);
    let responses = log.deliver(|| {
        vec![answer(
            ids[0],
            Response::Model {
                events: vec![json!({
                    "type": "response.failed",
                    "sequence_number": 0,
                    "response": { "error": { "code": "invalid_prompt", "message": "Rejected" } },
                })],
            },
        )]
    });
    let out = other
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    assert!(requests(&out).is_empty(), "{:?}", kinds(&out));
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
    other.freeze(session).await.unwrap();
}

#[tokio::test]
#[ignore = "requires bun run setup: the patched OpenCode and the thread plugin under .haas"]
async fn real_opencode_reopens_after_a_rollback() {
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
    assert_eq!(
        outputs(model_body(&out)),
        [("call_1".to_owned(), r#""speculative""#.to_owned())]
    );
    log.commit(out);

    // The rollback deletes that result and everything after it, and the harness manager
    // drops its session. Reopening on the same server must not keep any of the deleted events.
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
    assert_eq!(
        outputs(body),
        [("call_1".to_owned(), r#""replacement""#.to_owned())]
    );
    assert!(!body["input"].to_string().contains("speculative"), "{body}");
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

fn outputs(body: &Value) -> Vec<(String, String)> {
    body["input"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| item["type"] == "function_call_output")
        .map(|item| {
            (
                item["call_id"].as_str().unwrap().to_owned(),
                item["output"].to_string(),
            )
        })
        .collect()
}

#[tokio::test]
#[ignore = "requires bun run setup: the patched OpenCode and the thread plugin under .haas"]
async fn real_opencode_runs_workspace_tools_and_interrupts_open_calls() {
    let harness = start().await;
    let thread = thread();
    let mut log = TestLog::default();
    let mut session = log.open(&harness, &thread).await.unwrap();
    let responses = log.deliver(|| vec![user("Say hi, then echo twice")]);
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

    // The session is kept throughout, so results name requests it never learned the IDs of.
    let bash = json!({ "command": "echo hi", "description": "Say hi" });
    let responses = log.deliver(|| {
        vec![answer(
            ids[0],
            call_result("r1", &[("call_bash", "bash", bash.clone())]),
        )]
    });
    let out = harness
        .advance(&mut session, responses)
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
            assert_eq!(shell.argv[4], "echo hi");
            assert_eq!(shell.workdir, "/workspace/project");
            assert_eq!(shell.timeout_ms, Some(120_100));
        }
        _ => panic!("expected a shell call, got {:?}", kinds(&out)),
    }
    assert_eq!(
        tool_events(&out),
        [&Event::ToolStarted {
            call_id: "call_bash".into(),
            tool: "bash".into(),
            arguments: bash,
        }]
    );
    let ids = log.commit(out);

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
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    let body = model_body(&out);
    assert_eq!(
        outputs(body),
        [("call_bash".to_owned(), json!("hi\n").to_string())]
    );
    assert_eq!(
        tool_events(&out),
        [&Event::ToolFinished {
            call_id: "call_bash".into(),
            output: "hi\n".into(),
            is_error: false,
        }]
    );
    let ids = log.commit(out);

    let responses = log.deliver(|| {
        vec![answer(
            ids[0],
            call_result(
                "r2",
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
    log.commit(out);

    // An interrupt fails the open calls and ends the turn; the next message starts a new one.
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
    let aborted = |call_id: &str| Event::ToolFinished {
        call_id: call_id.into(),
        output: "Tool execution aborted".into(),
        is_error: true,
    };
    assert_eq!(tool_events(&out), [&aborted("call_a"), &aborted("call_b")]);
    log.commit(out);

    let responses = log.deliver(|| vec![user("Again")]);
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    assert_eq!(kinds(&out), ["clock"]);
    log.commit(out);
    let responses = log.answer_turn();
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    assert!(matches!(events(&out).first(), Some(Event::TurnStarted)));
    let body = model_body(&out);
    let failed: Vec<String> = outputs(body).into_iter().map(|(call, _)| call).collect();
    assert_eq!(failed, ["call_bash", "call_a", "call_b"], "{body}");
    // The processor's own output for calls an abort cut short.
    assert!(
        body.to_string().contains("Tool execution aborted"),
        "{body}"
    );
    let ids = log.commit(out);
    harness.freeze(session).await.unwrap();

    // The whole log replays, including the interrupted turn.
    let mut session = log.open(&harness, &thread).await.unwrap();
    let responses = log.deliver(|| vec![answer(ids[0], text_result("r3", "Stopped."))]);
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    assert!(requests(&out).is_empty(), "{:?}", kinds(&out));
    assert!(
        matches!(
            events(&out).last(),
            Some(Event::TurnFinished {
                outcome: TurnOutcome::Completed
            })
        ),
        "{:?}",
        events(&out)
    );
    log.commit(out);
    harness.freeze(session).await.unwrap();

    // No step is logged twice: each tool call and content part appears once.
    let mut seen = HashSet::new();
    for row in &log.rows {
        if let LogEntry::Log {
            event: Some(Event::ToolStarted { call_id: id, .. } | Event::Content { part_id: id, .. }),
            ..
        } = &row.entry
        {
            assert!(seen.insert(id.clone()), "{id} was logged twice");
        }
    }
}

#[tokio::test]
#[ignore = "requires bun run setup: the patched OpenCode and the thread plugin under .haas"]
async fn real_opencode_runs_todos_itself_and_asks_the_user_through_the_client() {
    let harness = start().await;
    let thread = thread();
    let mut log = TestLog::default();
    let mut session = log.open(&harness, &thread).await.unwrap();
    let responses = log.deliver(|| vec![user("Plan, then ask me")]);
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

    let todos = json!({ "todos": [{ "content": "Ask", "status": "pending", "priority": "high" }] });
    let question = json!({ "questions": [{
        "question": "Which one?", "header": "Pick",
        "options": [{ "label": "A", "description": "The first" }, { "label": "B", "description": "The second" }],
    }]});
    let responses = log.deliver(|| {
        vec![answer(
            ids[0],
            call_result(
                "r1",
                &[
                    ("call_todo", "todowrite", todos.clone()),
                    ("call_ask", "question", question.clone()),
                ],
            ),
        )]
    });
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    // The todo list is OpenCode's own; only the question leaves the harness, as it is.
    match requests(&out)[..] {
        [Request::Client(ToolCall { name, arguments })] => {
            assert_eq!(name, "question");
            assert_eq!(arguments, &question);
        }
        _ => panic!("expected one question, got {:?}", kinds(&out)),
    }
    let ids = log.commit(out);

    let reply = "User has answered your questions: \"Which one?\"=\"B\".";
    let responses = log.deliver(|| {
        vec![answer(
            ids[0],
            Response::Client(ToolResult::Output(reply.into())),
        )]
    });
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    let outputs = outputs(model_body(&out));
    assert_eq!(outputs[0].0, "call_todo");
    assert!(
        outputs[0].1.contains(r#"\"content\": \"Ask\""#),
        "{outputs:?}"
    );
    assert_eq!(
        outputs[1],
        ("call_ask".to_owned(), json!(reply).to_string())
    );
    log.commit(out);
    harness.freeze(session).await.unwrap();
}

#[tokio::test]
#[ignore = "requires bun run setup: the patched OpenCode and the thread plugin under .haas"]
async fn real_opencode_allows_its_doom_loop_and_answers_parallel_calls() {
    let harness = start().await;
    let thread = thread();
    let mut log = TestLog::default();
    let mut session = log.open(&harness, &thread).await.unwrap();
    let responses = log.deliver(|| vec![user("Echo x three times")]);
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

    // Three identical calls in one step are OpenCode's doom loop, which is allowed without asking.
    let same = json!({ "text": "x" });
    let calls = [
        ("call_1", "echo", same.clone()),
        ("call_2", "echo", same.clone()),
        ("call_3", "echo", same),
    ];
    let responses = log.deliver(|| vec![answer(ids[0], call_result("r1", &calls))]);
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    assert_eq!(kinds(&out), ["tool", "tool", "tool"]);
    let ids = log.commit(out);

    // The kept session learned all three requests' IDs from the commit.
    let responses = log.deliver(|| {
        vec![
            answer(ids[2], Response::Client(ToolResult::Output("three".into()))),
            answer(ids[0], Response::Client(ToolResult::Output("one".into()))),
            answer(
                ids[1],
                Response::Client(ToolResult::Error("two failed".into())),
            ),
        ]
    });
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    let outputs = outputs(model_body(&out));
    let calls: Vec<&str> = outputs.iter().map(|(call, _)| call.as_str()).collect();
    assert_eq!(calls, ["call_1", "call_2", "call_3"]);
    assert!(outputs[0].1.contains("one") && outputs[2].1.contains("three"));
    assert!(outputs[1].1.contains("two failed"), "{outputs:?}");
    log.commit(out);
    harness.freeze(session).await.unwrap();
}

#[tokio::test]
#[ignore = "requires bun run setup: the patched OpenCode and the thread plugin under .haas"]
async fn real_opencode_reads_the_clock_again_after_an_interrupt_before_the_turn() {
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
#[ignore = "requires bun run setup: the patched OpenCode and the thread plugin under .haas"]
async fn real_opencode_attaches_an_image_it_reads_for_the_model() {
    let store = TestStore::new();
    let harness = start_with(&store).await;
    let thread = thread();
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
    assert_eq!(kinds(&out), ["model"]);
    let ids = log.commit(out);

    // A 1x1 PNG, within OpenCode's limits, so the model gets its bytes unchanged.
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
    let responses = log.deliver(|| {
        vec![answer(
            ids[0],
            call_result(
                "r1",
                &[(
                    "call_1",
                    "read",
                    json!({ "filePath": frame.to_string_lossy() }),
                )],
            ),
        )]
    });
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
    // OpenCode passes the image's reference to the model request as it is.
    let stored = Image::store(&*store.store, "image/png".into(), Bytes::from_static(png));
    let reference = stored.await.unwrap().url;
    let body = model_body(&out).to_string();
    let image = json!({ "type": "input_image", "image_url": reference }).to_string();
    assert!(body.contains(&image), "{body}");
    assert!(body.contains("Image read successfully"), "{body}");
    log.commit(out);

    // A session reopened from the log still holds the attachment.
    harness.freeze(session).await.unwrap();
    let session = log.open(&harness, &thread).await.unwrap();
    let part = session.view.tool("call_1").unwrap();
    assert_eq!(
        part["state"]["attachments"][0]["mime"], "image/png",
        "{part}"
    );
    assert_eq!(part["state"]["attachments"][0]["url"], reference, "{part}");
}

/// The tools a session's first model request offers, sorted.
async fn first_tools(harness: &OpenCodeHarness, thread: &ThreadConfiguration) -> Vec<String> {
    let mut log = TestLog::default();
    let mut session = log.open(harness, thread).await.unwrap();
    let responses = log.deliver(|| vec![user("Hi")]);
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
    let mut tools: Vec<String> = model_body(&out)["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap().to_owned())
        .collect();
    tools.sort();
    harness.freeze(session).await.unwrap();
    tools
}

#[tokio::test]
#[ignore = "requires bun run setup: the patched OpenCode and the thread plugin under .haas"]
async fn real_opencode_runs_a_task_as_a_child_thread_and_waits_for_it() {
    let harness = start().await;
    let thread = thread();
    let mut log = TestLog::default();
    let mut session = log.open(&harness, &thread).await.unwrap();
    let responses = log.deliver(|| vec![user("Delegate")]);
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

    let task =
        json!({ "description": "Find it", "prompt": "Find the bug", "subagent_type": "general" });
    let responses = log.deliver(|| {
        vec![answer(
            ids[0],
            call_result("r1", &[("call_task", "task", task.clone())]),
        )]
    });
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    let spawn = AgentSpawn {
        prompt: "Find the bug".into(),
        name: None,
        agent_type: Some("general".into()),
        fork: Fork::None,
        model: None,
        reasoning_effort: None,
    };
    assert_eq!(
        requests(&out),
        [&Request::Agent(AgentRequest::Spawn(spawn))]
    );
    let ids = log.commit(out);

    // Once the child exists, the call waits for it.
    let child = ThreadId(7);
    let responses = log.deliver(|| {
        vec![answer(
            ids[0],
            Response::Agent(AgentResponse::Spawned { thread: child }),
        )]
    });
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    assert_eq!(
        requests(&out),
        [&Request::Agent(AgentRequest::Wait {
            threads: vec![child],
            timeout_ms: None,
        })]
    );
    let ids = log.commit(out);

    // A restored session waits for the same child.
    harness.freeze(session).await.unwrap();
    let mut session = log.open(&harness, &thread).await.unwrap();
    assert!(session.children.contains(&child));
    assert!(session.requested.contains("call_task"));

    let waited = AgentResponse::Waited {
        updates: vec![AgentState {
            thread: child,
            name: None,
            status: AgentStatus::Completed(Some("Found it".into())),
        }],
        timed_out: false,
    };
    let responses = log.deliver(|| vec![answer(ids[0], Response::Agent(waited.clone()))]);
    let out = harness
        .advance(&mut session, responses)
        .await
        .unwrap()
        .entries;
    assert_eq!(
        outputs(model_body(&out)),
        [(
            "call_task".to_owned(),
            json!(
                "<task id=\"7\" state=\"completed\">\n<task_result>\nFound it\n</task_result>\n</task>"
            )
            .to_string()
        )]
    );
    log.commit(out);
    harness.freeze(session).await.unwrap();

    // The child's own session has `task`'s permissions for its agent: no tasks of its own.
    // `general`'s own rules mention `todowrite`, so it keeps it, under HaaS's allow-all
    // configuration as natively.
    let child = ThreadConfiguration {
        agent: Some("general".into()),
        depth: 1,
        ..thread
    };
    let tools = first_tools(&harness, &child).await;
    assert!(!tools.contains(&"task".to_owned()), "{tools:?}");
    assert!(tools.contains(&"todowrite".to_owned()), "{tools:?}");
    assert!(tools.contains(&"bash".to_owned()), "{tools:?}");
}
