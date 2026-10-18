use std::{fs::OpenOptions, io::Write, time::Duration};

use serde_json::{Value, json};
use tokio::time::timeout;

use super::{CodexThread, Rollouts};
use crate::harness::{ContentKind, Event, TurnOutcome};

/// A turn Codex 0.163 recorded: the model runs `echo hi`, then answers "Done.".
const TURN: &str = include_str!("../../../../tests/fixtures/codex_rollout.jsonl");

#[tokio::test]
async fn a_rollout_written_in_pieces_decodes_into_its_events() {
    let sessions = tempfile::tempdir().unwrap();
    let mut rollouts = Rollouts::watch(sessions.path()).unwrap();
    // As Codex does, in a directory for the day, made after the watch began.
    let day = sessions.path().join("2026/10/18");
    std::fs::create_dir_all(&day).unwrap();
    let mut file = OpenOptions::new()
        .create_new(true)
        .append(true)
        .open(day.join("rollout-2026-10-18T10-48-32-01a15021.jsonl"))
        .unwrap();
    // Split inside a line, so its first half arrives alone.
    let (first, second) = TURN.split_at(TURN.len() / 2);
    file.write_all(first.as_bytes()).unwrap();
    file.write_all(second.as_bytes()).unwrap();

    let mut lines = Vec::new();
    while lines.len() < TURN.lines().count() {
        let written = timeout(Duration::from_secs(10), rollouts.next())
            .await
            .expect("Codex's lines arrive")
            .unwrap();
        assert_eq!(
            written.thread,
            CodexThread {
                id: "01a15021-2738-7423-abbd-d87428787dbe".to_owned(),
                parent: None,
            }
        );
        lines.extend(written.lines);
    }

    let recorded: Vec<Value> = TURN
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(
        lines.iter().map(|line| &line.line).collect::<Vec<_>>(),
        recorded.iter().collect::<Vec<_>>()
    );
    assert_eq!(lines[0].harness_time, 1_792_345_712_452);
    let usage = |input: u64, output: u64| {
        json!({
            "input_tokens": input,
            "cached_input_tokens": 0,
            "cache_write_input_tokens": 0,
            "output_tokens": output,
            "reasoning_output_tokens": 0,
            "total_tokens": input + output,
        })
    };
    assert_eq!(
        lines
            .iter()
            .filter_map(|line| line.event.clone())
            .collect::<Vec<_>>(),
        [
            Event::TurnStarted,
            // Codex records a call's usage after the items it answered with.
            Event::ToolStarted {
                call_id: "call_1".to_owned(),
                tool: "exec_command".to_owned(),
                arguments: json!({ "cmd": "echo hi" }),
            },
            Event::ModelCalled {
                response_id: "resp_0".to_owned(),
                model: "gpt-5.5".to_owned(),
                usage: usage(100, 10),
            },
            Event::ToolFinished {
                call_id: "call_1".to_owned(),
                output: "Chunk ID: 3d3cc4\nWall time: 0.0000 seconds\nProcess exited with code 0\n\
                         Original token count: 1\nOutput:\nhi\n"
                    .to_owned(),
                is_error: false,
            },
            Event::Content {
                message_id: "msg_01a15021-27d1-7521-89b9-eff6c2b751b6".to_owned(),
                part_id: "0".to_owned(),
                kind: ContentKind::Text,
                text: "Done.".to_owned(),
            },
            Event::ModelCalled {
                response_id: "resp_1".to_owned(),
                model: "gpt-5.5".to_owned(),
                usage: usage(101, 10),
            },
            Event::TurnFinished {
                outcome: TurnOutcome::Completed,
            },
        ]
    );
}
