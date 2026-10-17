use std::collections::HashSet;

use codex_code_mode_protocol::CodeModeToolKind;
use serde_json::{Value, json};

use super::*;

const EXEC: &str = "call_exec";

fn echo() -> NestedTool {
    NestedTool {
        name: "echo".into(),
        tool: "echo".into(),
        namespace: None,
        global_name: "echo".into(),
        description: "Echo.".into(),
        kind: CodeModeToolKind::Function,
    }
}

fn cells() -> Cells {
    let mut cells = Cells::default();
    cells.set_tools(vec![echo()]);
    cells
}

fn records(out: &[LogEntry]) -> Vec<Record> {
    out.iter()
        .filter_map(|entry| match entry {
            LogEntry::Log {
                native: Some(native),
                ..
            } => match serde_json::from_value::<Native>(native.clone()).ok()? {
                Native::Cell(record) => Some(record),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

/// The cells the log `out` rebuilds, with the `exec` call still open unless it was answered.
async fn rebuild(out: &[LogEntry]) -> Cells {
    let records = records(out);
    let answered = records
        .iter()
        .any(|record| matches!(record, Record::Observed { call_id, .. } if call_id == EXEC));
    let open: HashSet<String> = if answered {
        HashSet::new()
    } else {
        HashSet::from([EXEC.to_owned()])
    };
    let mut cells = Cells::default();
    for record in records {
        cells.read(record);
    }
    cells.replay(&open).await.expect("the log replays");
    cells
}

/// One batch: run what earlier batches queued.
async fn run(cells: &mut Cells, now: u64, in_turn: bool, out: &mut Vec<LogEntry>) -> Vec<Happened> {
    cells.run(now, in_turn, out).await.expect("the cells run")
}

fn outputs(happened: &[Happened]) -> Vec<&Value> {
    happened
        .iter()
        .filter_map(|happened| match happened {
            Happened::Output { output, .. } => Some(output),
            _ => None,
        })
        .collect()
}

fn text_items(output: &Value) -> Vec<&str> {
    output
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["text"].as_str().unwrap())
        .collect()
}

const SCRIPT: &str = r#"
const a = await tools.echo({ n: 1 });
text(`a=${JSON.stringify(a)}`);
const b = await tools.echo({ n: 2, at: Date.now() });
await new Promise((resolve) => setTimeout(resolve, 0));
text(`b=${JSON.stringify(b)} ${Date.now()} ${Math.random()}`);
store("k", b);
"#;

/// How many steps [`operate`] has.
const OPERATIONS: usize = 12;

/// Step `index` of a session's life: the cell starts, its calls are requested and answered, time
/// passes, and batches run what earlier ones queued.
async fn operate(index: usize, cells: &mut Cells, out: &mut Vec<LogEntry>) -> Vec<Happened> {
    match index {
        0 => {
            cells
                .start(EXEC, SCRIPT, true, 1_000, out)
                .expect("the cell starts");
            Vec::new()
        }
        1 => run(cells, 1_000, true, out).await,
        2 => {
            cells.request(1, "tool-1", json!({ "kind": "first" }), out);
            Vec::new()
        }
        3 => {
            cells.deliver(1, "tool-1", Ok(r#""one""#.into()), 2_000, out);
            Vec::new()
        }
        4 => run(cells, 2_000, true, out).await,
        5 => {
            cells.request(1, "tool-2", json!({}), out);
            Vec::new()
        }
        6 => cells.tick(12_000, out),
        7 => {
            cells.deliver(1, "tool-2", Ok(r#"{"two":2}"#.into()), 13_000, out);
            Vec::new()
        }
        8 => run(cells, 13_000, true, out).await,
        9 => cells.tick(13_000, out),
        10 => run(cells, 13_000, true, out).await,
        _ => cells
            .wait("call_wait", r#"{"cell_id":"1"}"#, 14_000, out)
            .expect("the cell exists"),
    }
}

#[tokio::test]
async fn a_session_rebuilt_from_its_log_at_any_point_carries_on_identically() {
    for crash in 1..OPERATIONS {
        let mut live = cells();
        let mut out = Vec::new();
        for index in 0..crash {
            operate(index, &mut live, &mut out).await;
        }
        let mut rebuilt = rebuild(&out).await;
        // The reopened session's first batch only marks a queued run as retried.
        let mut retried = Vec::new();
        assert!(run(&mut rebuilt, 0, true, &mut retried).await.is_empty());
        assert!(
            records(&retried)
                .iter()
                .all(|record| matches!(record, Record::Retry { .. })),
            "after operation {crash}"
        );
        let (mut live_out, mut rebuilt_out) = (Vec::new(), Vec::new());
        for index in crash..OPERATIONS {
            let live_happened = operate(index, &mut live, &mut live_out).await;
            let rebuilt_happened = operate(index, &mut rebuilt, &mut rebuilt_out).await;
            assert_eq!(rebuilt_happened, live_happened, "after operation {crash}");
        }
        assert_eq!(
            records(&rebuilt_out),
            records(&live_out),
            "after operation {crash}"
        );
        assert_eq!(rebuilt.stored, live.stored);
    }
}

#[tokio::test]
async fn the_session_runs_the_script_as_codex_would() {
    let mut cells = cells();
    let mut out = Vec::new();
    let mut happened = Vec::new();
    for index in 0..OPERATIONS {
        happened.extend(operate(index, &mut cells, &mut out).await);
    }
    let shown = outputs(&happened);
    assert_eq!(shown.len(), 2);
    // The exec call yielded at its deadline, ten seconds and a second's grace after it started.
    assert_eq!(
        text_items(shown[0]),
        [
            "Script running with cell ID 1\nWall time 11.0 seconds\nOutput:\n",
            r#"a="one""#,
        ]
    );
    let completed = text_items(shown[1]);
    assert_eq!(
        completed[0],
        "Script completed\nWall time 0.0 seconds\nOutput:\n"
    );
    assert!(
        completed[1].starts_with(r#"b={"two":2} 13000 0."#),
        "{completed:?}"
    );
    assert_eq!(cells.stored["k"], json!({ "two": 2 }));
    // A finished cell closes once its result is shown.
    let missing = cells.wait("call_again", r#"{"cell_id":"1"}"#, 15_000, &mut out);
    assert_eq!(
        text_items(outputs(&missing.unwrap())[0]),
        [
            "Script failed\nWall time 0.0 seconds\nOutput:\n",
            "Script error:\nexec cell 1 not found",
        ]
    );
}

#[tokio::test]
async fn a_run_that_never_finishes_twice_ends_its_cell() {
    let mut out = Vec::new();
    let mut live = cells();
    for index in 0..4 {
        operate(index, &mut live, &mut out).await;
    }
    // The step queued by the delivery never finishes: its manager dies running it.
    let mut first = rebuild(&out).await;
    run(&mut first, 3_000, true, &mut out).await;
    assert!(matches!(
        records(&out).last(),
        Some(Record::Retry { cell: 1 })
    ));
    // The retry dies too.
    let mut second = rebuild(&out).await;
    let ended = run(&mut second, 4_000, true, &mut out).await;
    assert_eq!(
        text_items(outputs(&ended)[0]),
        [
            "Script failed\nWall time 3.0 seconds\nOutput:\n",
            "Script error:\nexec runtime ended unexpectedly",
        ]
    );
    assert!(matches!(
        records(&out).last(),
        Some(Record::Observed { cell: 1, .. })
    ));
    assert!(second.wake_at().is_none());
}

#[tokio::test]
async fn a_retried_run_that_finishes_carries_on() {
    let mut out = Vec::new();
    let mut live = cells();
    for index in 0..4 {
        operate(index, &mut live, &mut out).await;
    }
    let mut reopened = rebuild(&out).await;
    run(&mut reopened, 3_000, true, &mut out).await;
    let ran = run(&mut reopened, 3_000, true, &mut out).await;
    assert_eq!(
        ran,
        [Happened::Call {
            cell: 1,
            id: "tool-2".into()
        }]
    );
    let mut again = rebuild(&out).await;
    assert!(
        run(&mut again, 3_000, true, &mut Vec::new())
            .await
            .is_empty()
    );
    assert_eq!(again.held(), [(1, "tool-2".to_owned())]);
}

#[tokio::test]
async fn input_that_arrived_reaches_the_script_before_its_observer_yields() {
    let mut cells = cells();
    let mut out = Vec::new();
    cells
        .start(EXEC, "text(await tools.echo());", true, 0, &mut out)
        .unwrap();
    run(&mut cells, 0, true, &mut out).await;
    cells.request(1, "tool-1", json!({}), &mut out);
    // The answer arrives after the exec call's deadline, before any tick saw it pass.
    cells.deliver(1, "tool-1", Ok(r#""late""#.into()), 20_000, &mut out);
    assert!(cells.tick(20_000, &mut out).is_empty());
    let finished = run(&mut cells, 20_000, true, &mut out).await;
    assert_eq!(
        text_items(outputs(&finished)[0]),
        [
            "Script completed\nWall time 20.0 seconds\nOutput:\n",
            "late"
        ]
    );
}

#[tokio::test]
#[should_panic(expected = "diverged from its log")]
async fn a_replay_that_makes_a_different_call_panics() {
    let mut cells = cells();
    let mut out = Vec::new();
    for index in 0..3 {
        operate(index, &mut cells, &mut out).await;
    }
    let mut tampered = records(&out);
    for record in &mut tampered {
        if let Record::Request { input, .. } = record {
            *input = Some(json!({ "n": 99 }));
        }
    }
    let mut rebuilt = Cells::default();
    for record in tampered {
        rebuilt.read(record);
    }
    let _ = rebuilt.replay(&HashSet::from([EXEC.to_owned()])).await;
}

#[tokio::test]
async fn an_immediate_result_is_the_exec_output() {
    let mut cells = cells();
    let mut out = Vec::new();
    cells
        .start(
            EXEC,
            "text('hi'); image('data:image/png;base64,AA');",
            true,
            0,
            &mut out,
        )
        .unwrap();
    let happened = run(&mut cells, 0, true, &mut out).await;
    assert_eq!(
        *outputs(&happened)[0],
        json!([
            { "type": "input_text", "text": "Script completed\nWall time 0.0 seconds\nOutput:\n" },
            { "type": "input_text", "text": "hi" },
            { "type": "input_image", "image_url": "data:image/png;base64,AA", "detail": "high" },
        ])
    );
    cells
        .start("call_2", "throw 'bad';", true, 0, &mut out)
        .unwrap();
    let failed = run(&mut cells, 0, true, &mut out).await;
    assert_eq!(text_items(outputs(&failed)[0])[1], "Script error:\nbad");
}

#[tokio::test]
async fn a_cell_out_of_heap_ends_alone_as_codex_ends_a_dead_runtime() {
    let mut cells = cells();
    let mut out = Vec::new();
    cells
        .start(EXEC, "text(await tools.echo());", true, 0, &mut out)
        .unwrap();
    cells
        .start(
            "call_2",
            "text('before'); const keep = []; while (true) keep.push(new Array(1e6).fill(1));",
            true,
            0,
            &mut out,
        )
        .unwrap();
    let failed = run(&mut cells, 0, true, &mut out).await;
    assert_eq!(
        text_items(outputs(&failed)[0]),
        [
            "Script failed\nWall time 0.0 seconds\nOutput:\n",
            "before",
            "Script error:\nexec runtime ended unexpectedly",
        ]
    );
    cells.request(1, "tool-1", json!({}), &mut out);
    cells.deliver(1, "tool-1", Ok(r#""still here""#.into()), 0, &mut out);
    let finished = run(&mut cells, 0, true, &mut out).await;
    assert_eq!(text_items(outputs(&finished)[0])[1], "still here");
}

#[test]
fn exec_rejects_what_codex_rejects() {
    let mut cells = cells();
    let mut out = Vec::new();
    assert_eq!(
        cells.start(EXEC, "{}", false, 0, &mut out),
        Err("exec expects raw JavaScript source text".to_owned())
    );
    assert_eq!(
        cells.start(EXEC, "  ", true, 0, &mut out),
        Err(
            "exec expects raw JavaScript source text (non-empty). Provide JS only, optionally \
             with first-line `// @exec: {\"yield_time_ms\": 10000, \"max_output_tokens\": 1000}`."
                .to_owned()
        )
    );
    assert!(out.is_empty());
}

#[test]
#[should_panic(expected = "nested tools are listed before an exec starts")]
fn exec_needs_the_listed_tools() {
    Cells::default()
        .start(EXEC, "text(1)", true, 0, &mut Vec::new())
        .unwrap();
}

#[tokio::test]
async fn calls_outside_a_turn_are_held_until_requested() {
    let mut cells = cells();
    let mut out = Vec::new();
    cells
        .start(EXEC, "await tools.echo();", true, 0, &mut out)
        .unwrap();
    let happened = run(&mut cells, 0, false, &mut out).await;
    assert_eq!(
        happened,
        [Happened::Call {
            cell: 1,
            id: "tool-1".into()
        }]
    );
    assert_eq!(cells.held(), [(1, "tool-1".to_owned())]);
    cells.request(1, "tool-1", Value::Null, &mut out);
    assert!(cells.held().is_empty());
    assert_eq!(
        cells.requested(1, "tool-1").map(|(tool, _)| tool),
        Some(&echo())
    );
}

#[tokio::test]
async fn notifications_reach_the_turn_only_while_it_runs() {
    let mut cells = cells();
    let mut out = Vec::new();
    cells
        .start(EXEC, "notify('a'); await tools.echo();", true, 0, &mut out)
        .unwrap();
    let quiet = run(&mut cells, 0, false, &mut out).await;
    assert!(
        !quiet
            .iter()
            .any(|happened| matches!(happened, Happened::Notify(_)))
    );
    cells
        .start(
            "call_2",
            "notify('b'); await tools.echo();",
            true,
            0,
            &mut out,
        )
        .unwrap();
    let loud = run(&mut cells, 0, true, &mut out).await;
    assert!(loud.contains(&Happened::Notify(json!({
        "type": "custom_tool_call_output", "call_id": "call_2", "name": "exec", "output": "b",
    }))));
}

#[tokio::test]
async fn terminated_cells_keep_no_stored_values() {
    let mut cells = cells();
    let mut out = Vec::new();
    cells
        .start(EXEC, "store('done', 1);", true, 0, &mut out)
        .unwrap();
    run(&mut cells, 0, true, &mut out).await;
    cells
        .start(
            "call_2",
            "store('lost', 1); await tools.echo();",
            true,
            0,
            &mut out,
        )
        .unwrap();
    run(&mut cells, 0, true, &mut out).await;
    cells.tick(20_000, &mut out);
    let terminated = cells
        .wait(
            "call_wait",
            r#"{"cell_id":"2","terminate":true}"#,
            21_000,
            &mut out,
        )
        .unwrap();
    assert_eq!(
        text_items(outputs(&terminated)[0])[0],
        "Script terminated\nWall time 0.0 seconds\nOutput:\n"
    );
    cells
        .start(
            "call_3",
            "text(JSON.stringify([load('done'), load('lost')]));",
            true,
            0,
            &mut out,
        )
        .unwrap();
    let reader = run(&mut cells, 0, true, &mut out).await;
    assert_eq!(text_items(outputs(&reader)[0])[1], "[1,null]");
    assert_eq!(rebuild(&out).await.stored, cells.stored);
}

#[tokio::test]
async fn a_second_observer_is_refused_as_codex_refuses_it() {
    let mut cells = cells();
    let mut out = Vec::new();
    cells
        .start(EXEC, "await tools.echo();", true, 0, &mut out)
        .unwrap();
    assert_eq!(cells.wake_at(), Some(0), "the queued launch is due at once");
    run(&mut cells, 0, true, &mut out).await;
    assert_eq!(
        cells.wait("call_wait", r#"{"cell_id":"1"}"#, 1, &mut out),
        Err("exec cell 1 already has an active observer".to_owned())
    );
    cells.drop_observers();
    assert_eq!(
        cells.wait("call_wait", r#"{"cell_id":"1"}"#, 1, &mut out),
        Ok(Vec::new())
    );
    assert_eq!(cells.wake_at(), Some(1 + 11_000));
}
