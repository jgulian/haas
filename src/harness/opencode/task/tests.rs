use super::*;

fn agents() -> Agents {
    Agents::read(&json!([
        { "name": "general", "permission": [{ "permission": "*", "pattern": "*", "action": "allow" }] },
        { "name": "planner", "permission": [{ "permission": "todowrite", "pattern": "*", "action": "allow" }] },
    ]))
    .unwrap()
}

fn input(task_id: Option<&str>) -> Value {
    json!({
        "description": "Find it",
        "prompt": "Find the bug",
        "subagent_type": "general",
        "task_id": task_id,
    })
}

fn failure(plan: Plan) -> String {
    match plan {
        Plan::Done(CallOutcome::Failed(error)) => error,
        _ => panic!("expected a failure"),
    }
}

fn request(plan: Plan) -> AgentRequest {
    match plan {
        Plan::Agent { request, context } => {
            assert_eq!(context, json!({ "description": "Find it" }));
            request
        }
        _ => panic!("expected an agent request"),
    }
}

#[test]
fn a_task_spawns_a_child_or_resumes_a_known_one() {
    let children = HashSet::from([ThreadId(7)]);
    let spawn = AgentRequest::Spawn(AgentSpawn {
        prompt: "Find the bug".into(),
        name: None,
        agent_type: Some("general".into()),
        fork: Fork::None,
        model: None,
        reasoning_effort: None,
    });
    assert_eq!(request(plan(&input(None), 0, &agents(), &children)), spawn);
    // An ID that names no child of this session starts afresh, as OpenCode does.
    assert_eq!(
        request(plan(&input(Some("8")), 0, &agents(), &children)),
        spawn
    );
    assert_eq!(
        request(plan(&input(Some("ses_x")), 0, &agents(), &children)),
        spawn
    );
    assert_eq!(
        request(plan(&input(Some("7")), 0, &agents(), &children)),
        AgentRequest::Interact {
            thread: ThreadId(7),
            input: AgentInput::Message {
                text: "Find the bug".into(),
                start_turn: true,
            },
        }
    );
}

#[test]
fn a_task_fails_past_the_depth_limit_or_for_an_unknown_agent() {
    let children = HashSet::new();
    assert_eq!(
        failure(plan(&input(None), 1, &agents(), &children)),
        "Subagent depth limit reached (1). Increase \"subagent_depth\" to allow nested subagents."
    );
    let mut unknown = input(None);
    unknown["subagent_type"] = json!("nobody");
    assert_eq!(
        failure(plan(&unknown, 0, &agents(), &children)),
        "Unknown agent type: nobody is not a valid agent type"
    );
}

#[test]
fn a_child_status_becomes_the_native_output() {
    let context = json!({ "description": "Find it" });
    let CallOutcome::Completed { output, title, .. } = finish(
        ThreadId(7),
        AgentStatus::Completed(Some("Found it".into())),
        &context,
    ) else {
        panic!("a completed child completes the call");
    };
    assert_eq!(
        output,
        "<task id=\"7\" state=\"completed\">\n<task_result>\nFound it\n</task_result>\n</task>"
    );
    assert_eq!(title, "Find it");
    let failed = |status| match finish(ThreadId(7), status, &context) {
        CallOutcome::Failed(error) => error,
        _ => panic!("expected a failure"),
    };
    assert_eq!(
        failed(AgentStatus::Errored("Overloaded".into())),
        "Subagent failed (task_id: 7): Overloaded"
    );
    assert_eq!(failed(AgentStatus::Interrupted), "Task cancelled");
    assert_eq!(failed(AgentStatus::Closed), "Task cancelled");
}

#[test]
fn a_subagent_session_denies_what_its_agent_does_not_mention() {
    let agents = agents();
    assert_eq!(
        agents.session_permission("general"),
        json!([
            { "permission": "todowrite", "pattern": "*", "action": "deny" },
            { "permission": "task", "pattern": "*", "action": "deny" },
        ])
    );
    assert_eq!(
        agents.session_permission("planner"),
        json!([{ "permission": "task", "pattern": "*", "action": "deny" }])
    );
}
