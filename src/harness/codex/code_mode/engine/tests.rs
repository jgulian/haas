use std::{collections::BTreeMap, sync::atomic::AtomicUsize, time::Duration};

use codex_code_mode_protocol::CodeModeToolKind;
use serde_json::{Value, json};

use super::*;

fn tool(name: &str) -> NestedTool {
    NestedTool {
        name: name.into(),
        tool: name.into(),
        namespace: None,
        global_name: name.into(),
        description: format!("The {name} tool."),
        kind: CodeModeToolKind::Function,
    }
}

fn launch(code: &str, seed: u64) -> Launch {
    Launch {
        code: code.into(),
        tools: vec![tool("echo"), tool("slow")],
        stored: BTreeMap::from([("count".to_owned(), json!(1))]),
        seed,
        at: 1_700_000_000_000,
    }
}

async fn start(code: &str, seed: u64) -> (Engine, Outcome) {
    let (engine, _, outcome) = Engine::start(launch(code, seed), Some(CODE_MODE_STEP_BUDGET))
        .await
        .unwrap();
    (engine, outcome)
}

fn texts(effects: &[Effect]) -> Vec<String> {
    effects
        .iter()
        .filter_map(|effect| match effect {
            Effect::Item(FunctionCallOutputContentItem::InputText { text }) => Some(text.clone()),
            _ => None,
        })
        .collect()
}

fn finished(effects: &[Effect]) -> Option<&Option<String>> {
    effects.iter().find_map(|effect| match effect {
        Effect::Finished { error, .. } => Some(error),
        _ => None,
    })
}

/// Scripts that exercise every input and every source of nondeterminism a cell has.
const SCRIPTS: &[&str] = &[
    r#"
const [a, b] = await Promise.all([tools.echo({ n: 1 }), tools.slow({ n: 2 })]);
text(JSON.stringify([a, b, Date.now(), Math.random()]));
const winner = await Promise.race([
    tools.echo({ n: 3 }),
    new Promise((resolve) => setTimeout(() => resolve("timer"), 50)),
]);
text(winner);
store("count", (load("count") ?? 0) + 1);
"#,
    r#"
let total = 0;
for (let i = 0; i < 4; i++) {
    const values = Array.from({ length: 50 }, () => Math.random());
    values.sort();
    total += values[0];
    const result = await tools.echo({ i, at: new Date().toISOString() });
    text(result);
    if (i === 2) yield_control();
}
notify(`total ${total.toFixed(6)}`);
text(String(new Date()));
"#,
    r#"
const pending = [];
for (let i = 0; i < 3; i++) {
    pending.push(new Promise((resolve) => setTimeout(() => resolve(i), 10 * (3 - i))));
}
const order = [];
await Promise.all(pending.map((p) => p.then((value) => order.push(value, Date.now()))));
try {
    await tools.slow({});
} catch (error) {
    text(`caught ${error}`);
}
text(JSON.stringify(order));
"#,
    r#"
const formatter = new Intl.DateTimeFormat("en-US", { timeZone: "UTC", timeStyle: "medium" });
const seen = [formatter.format(), Temporal.Now.instant().epochMilliseconds];
await tools.echo({ seen });
seen.push(formatter.formatToParts().length, Temporal.Now.plainTimeISO("UTC").toString());
await tools.slow({ seen });
text(JSON.stringify([...seen, new Intl.DateTimeFormat("en-US", { timeZone: "UTC" }).format()]));
"#,
    r#"
function recurse(depth) { return depth === 0 ? 0 : 1 + recurse(depth - 1); }
let depth = 0;
try { depth = recurse(1e6); } catch (error) { text(`overflow ${String(error).slice(0, 40)}`); }
const map = new Map();
for (let i = 0; i < 100; i++) map.set(Math.random().toString(36).slice(2), i);
text([...map.keys()].slice(0, 3).join(","));
await tools.echo({ depth });
throw new Error("done");
"#,
];

/// A deterministic choice of what happens next to a cell: which pending call or timer, with
/// what result, at what time.
struct Chooser(u64);

impl Chooser {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }
}

/// Run `code` with inputs a seeded chooser picks among the cell's pending calls and timers,
/// returning every step's input and effects.
async fn explore(code: &str, seed: u64) -> (Vec<(Input, u64)>, Vec<Vec<Effect>>) {
    let (mut engine, outcome) = start(code, seed).await;
    let mut chooser = Chooser(seed);
    let mut calls: Vec<String> = Vec::new();
    let mut timers: BTreeMap<u64, u64> = BTreeMap::new();
    let mut inputs = Vec::new();
    let mut outputs = vec![outcome.effects];
    let mut at = 1_700_000_000_000;
    for _ in 0..40 {
        let effects = outputs.last().unwrap();
        if finished(effects).is_some() {
            break;
        }
        for effect in effects {
            match effect {
                Effect::Call { id, .. } => calls.push(id.clone()),
                Effect::Timer { id, due } => {
                    timers.insert(*id, *due);
                }
                Effect::ClearTimer(id) => {
                    timers.remove(id);
                }
                _ => {}
            }
        }
        if calls.is_empty() && timers.is_empty() {
            break;
        }
        at += chooser.next() % 100;
        let pick = chooser.next() as usize % (calls.len() + timers.len());
        let input = if pick < calls.len() {
            let id = calls.remove(pick);
            let result = if chooser.next().is_multiple_of(4) {
                Err(format!("failed {id}"))
            } else {
                Ok(json!({ "id": id, "value": chooser.next() }).to_string())
            };
            Input::Tool { id, result }
        } else {
            let id = *timers.keys().nth(pick - calls.len()).unwrap();
            timers.remove(&id);
            Input::Timer { id }
        };
        inputs.push((input.clone(), at));
        outputs.push(
            engine
                .step(input, at, Some(CODE_MODE_STEP_BUDGET))
                .await
                .effects,
        );
    }
    (inputs, outputs)
}

/// Replay `inputs` into a fresh cell started from the same launch.
async fn replay(code: &str, seed: u64, inputs: &[(Input, u64)]) -> Vec<Vec<Effect>> {
    let (mut engine, _, outcome) = Engine::start(launch(code, seed), None).await.unwrap();
    let mut outputs = vec![outcome.effects];
    for (input, at) in inputs {
        outputs.push(engine.step(input.clone(), *at, None).await.effects);
    }
    outputs
}

#[tokio::test]
async fn a_cell_replayed_from_its_inputs_does_exactly_what_it_did() {
    for (index, code) in SCRIPTS.iter().enumerate() {
        for seed in 0..25 {
            let (inputs, original) = explore(code, seed).await;
            let replayed = replay(code, seed, &inputs).await;
            assert_eq!(replayed, original, "script {index}, seed {seed}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_cells_do_not_affect_each_other() {
    let mut expected = Vec::new();
    for seed in 0..8 {
        expected.push(explore(SCRIPTS[seed % SCRIPTS.len()], seed as u64).await);
    }
    let runs: Vec<_> = (0..8)
        .map(|seed| tokio::spawn(explore(SCRIPTS[seed % SCRIPTS.len()], seed as u64)))
        .collect();
    for (run, expected) in runs.into_iter().zip(expected) {
        assert_eq!(run.await.unwrap(), expected);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_running_step_leaves_the_runtime_free() {
    let ticks = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&ticks);
    let ticker = tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(10)).await;
            counter.fetch_add(1, Ordering::SeqCst);
        }
    });
    // The script's top level runs on the cell's thread until its budget stops it; this
    // runtime's only thread keeps running the ticker meanwhile.
    let code = "text('looping'); while (true) {}";
    let (_, _, outcome) = Engine::start(launch(code, 1), Some(Duration::from_millis(200)))
        .await
        .unwrap();
    ticker.abort();
    assert_eq!(outcome.killed, Some(Kill::Budget));
    assert_eq!(texts(&outcome.effects), ["looping"]);
    assert!(ticks.load(Ordering::SeqCst) >= 5);
}

#[tokio::test]
async fn time_and_randomness_come_from_the_log() {
    let code = "text(String(Date.now())); text(String(new Date().getTime())); \
                text(String(Math.random())); text(typeof WeakRef); \
                text(typeof FinalizationRegistry); text(String(Date.length));";
    let (_, first) = start(code, 7).await;
    let (_, again) = start(code, 7).await;
    let (_, other) = start(code, 8).await;
    let first = texts(&first.effects);
    assert_eq!(first[0], "1700000000000");
    assert_eq!(first[1], "1700000000000");
    assert_eq!(first[3..], ["undefined", "undefined", "7"]);
    assert_eq!(texts(&again.effects), first);
    assert_ne!(texts(&other.effects)[2], first[2]);

    let (mut engine, outcome) = start("await tools.echo(); text(String(Date.now()));", 7).await;
    assert!(finished(&outcome.effects).is_none());
    let input = Input::Tool {
        id: "tool-1".into(),
        result: Ok("null".into()),
    };
    let step = engine
        .step(input, 1_700_000_005_000, Some(CODE_MODE_STEP_BUDGET))
        .await;
    assert_eq!(texts(&step.effects), ["1700000005000"]);
}

#[tokio::test]
async fn every_clock_reads_the_log_however_late_the_replay() {
    let code = r#"
const formatter = new Intl.DateTimeFormat("en-US", {
    timeZone: "UTC", dateStyle: "full", timeStyle: "long",
});
text(formatter.format());
text(formatter.formatToParts().map((part) => part.value).join(""));
text(String(formatter.format === formatter.format));
text(String(Temporal.Now.instant().epochMilliseconds));
text(Temporal.Now.zonedDateTimeISO("UTC").toString());
text(Temporal.Now.plainDateTimeISO("UTC").toString());
text(Temporal.Now.plainDateISO("UTC").toString());
text(Temporal.Now.plainTimeISO("UTC").toString());
// Replacing the intrinsics the clock replacements use must not reach the host's clock.
Reflect.construct = (target) => target;
Reflect.apply = () => "patched";
Function.prototype.call = function () { return "patched"; };
text(String(new Date().getTime()));
text(new Intl.DateTimeFormat("en-US", { timeZone: "UTC", year: "numeric" }).format());
"#;
    let (_, first) = start(code, 1).await;
    let (_, later) = start(code, 1).await;
    assert_eq!(texts(&later.effects), texts(&first.effects));
    assert_eq!(
        texts(&first.effects),
        [
            "Tuesday, November 14, 2023 at 10:13:20 PM UTC",
            "Tuesday, November 14, 2023 at 10:13:20 PM UTC",
            "true",
            "1700000000000",
            "2023-11-14T22:13:20+00:00[UTC]",
            "2023-11-14T22:13:20",
            "2023-11-14",
            "22:13:20",
            "1700000000000",
            "2023",
        ]
    );
}

#[tokio::test]
async fn helpers_match_codex() {
    let code = r#"
text({ a: 1 });
image("data:image/png;base64,AAAA");
store("next", load("count") + 1);
notify("note");
const id = setTimeout(() => {}, 5);
clearTimeout(id);
text(ALL_TOOLS.map((tool) => tool.name).join(","));
exit();
text("unreachable");
"#;
    let (_, outcome) = start(code, 1).await;
    let effects = outcome.effects;
    assert_eq!(
        effects[0],
        Effect::Item(FunctionCallOutputContentItem::InputText {
            text: r#"{"a":1}"#.into()
        })
    );
    assert_eq!(
        effects[1],
        Effect::Item(FunctionCallOutputContentItem::InputImage {
            image_url: "data:image/png;base64,AAAA".into(),
            detail: Some(ImageDetail::High),
        })
    );
    assert_eq!(effects[2], Effect::Notify("note".into()));
    assert_eq!(
        effects[3],
        Effect::Timer {
            id: 1,
            due: 1_700_000_000_005
        }
    );
    assert_eq!(effects[4], Effect::ClearTimer(1));
    assert_eq!(texts(&effects), [r#"{"a":1}"#, "echo,slow"]);
    assert_eq!(
        effects.last(),
        Some(&Effect::Finished {
            error: None,
            writes: BTreeMap::from([("next".to_owned(), json!(2))]),
        })
    );
}

#[tokio::test]
async fn image_takes_a_view_image_result_that_holds_a_reference() {
    let code = r#"
image({ image_url: "haas-file:image/png;files/00000000-0000-0000-0000-000000000000", detail: "original" });
image("file:///image.png");
"#;
    let (_, outcome) = start(code, 1).await;
    assert_eq!(
        outcome.effects[0],
        Effect::Item(FunctionCallOutputContentItem::InputImage {
            image_url: "haas-file:image/png;files/00000000-0000-0000-0000-000000000000".into(),
            detail: Some(ImageDetail::Original),
        })
    );
    assert_eq!(
        finished(&outcome.effects),
        Some(&Some(INVALID_IMAGE_URL_ERROR.to_owned()))
    );
}

#[tokio::test]
async fn nested_calls_carry_their_tool_and_input() {
    let (_, outcome) = start("tools.slow({ x: 1 }); await tools.echo();", 1).await;
    assert_eq!(
        outcome.effects[..2],
        [
            Effect::Call {
                id: "tool-1".into(),
                tool: 1,
                input: Some(json!({ "x": 1 })),
            },
            Effect::Call {
                id: "tool-2".into(),
                tool: 0,
                input: None,
            },
        ]
    );
}

#[tokio::test]
async fn script_errors_and_rejections_end_the_cell_as_codex_does() {
    let (_, outcome) = start("throw new Error('boom');", 1).await;
    let error = finished(&outcome.effects).unwrap().as_deref().unwrap();
    assert!(error.starts_with("Error: boom"), "{error}");

    let (_, outcome) = start("import('fs');", 1).await;
    assert_eq!(finished(&outcome.effects), Some(&None));

    let (mut engine, _) = start("await tools.echo();", 1).await;
    let input = Input::Tool {
        id: "tool-1".into(),
        result: Err("nope".into()),
    };
    let step = engine.step(input, 1, Some(CODE_MODE_STEP_BUDGET)).await;
    assert_eq!(finished(&step.effects), Some(&Some("nope".to_owned())));
}

#[tokio::test]
async fn a_step_over_its_budget_is_stopped() {
    let code = "text('before'); while (true) {}";
    let (_, _, outcome) = Engine::start(launch(code, 1), Some(Duration::from_millis(100)))
        .await
        .unwrap();
    assert_eq!(outcome.killed, Some(Kill::Budget));
    assert_eq!(texts(&outcome.effects), ["before"]);
    assert!(finished(&outcome.effects).is_none());
}

#[tokio::test]
async fn dropping_a_cell_mid_step_ends_its_thread() {
    let code = "setTimeout(() => { while (true) {} }, 0); await new Promise(() => {});";
    let (mut engine, _) = start(code, 1).await;
    let handle = engine.handle.clone();
    let stepping = engine.step(Input::Timer { id: 1 }, 1, None);
    assert!(
        timeout(Duration::from_millis(200), stepping).await.is_err(),
        "the step loops forever"
    );
    drop(engine);
    // A no-op interrupt only reports whether the isolate still exists.
    unsafe extern "C" fn noop(_: v8::UnsafeRawIsolatePtr, _: *mut c_void) {}
    timeout(Duration::from_secs(10), async {
        while handle.request_interrupt(noop, std::ptr::null_mut()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the cell's isolate is gone");
}

#[tokio::test]
async fn a_heap_over_its_limit_is_stopped() {
    let code = "const keep = []; while (true) keep.push(new Array(1e6).fill(1));";
    let (_, _, outcome) = Engine::start(launch(code, 1), None).await.unwrap();
    assert_eq!(outcome.killed, Some(Kill::Memory));
}

#[tokio::test]
#[should_panic(expected = "an exec cell")]
async fn a_finished_cell_takes_no_more_inputs() {
    let (mut engine, outcome) = start("text('done');", 1).await;
    assert_eq!(finished(&outcome.effects), Some(&None));
    engine
        .step(Input::Timer { id: 1 }, 1, Some(CODE_MODE_STEP_BUDGET))
        .await;
}

#[test]
fn inputs_round_trip_through_the_log() {
    let input = Input::Tool {
        id: "tool-3".into(),
        result: Ok(r#"{"b":1,"a":2}"#.into()),
    };
    let stored = serde_json::to_value(&input).unwrap();
    assert_eq!(serde_json::from_value::<Input>(stored).unwrap(), input);
    let timer: Value = serde_json::to_value(Input::Timer { id: 2 }).unwrap();
    assert_eq!(timer, json!({ "kind": "timer", "id": 2 }));
}
