//! OpenCode's `task` tool as HaaS runs it: a call becomes a subagent request, a spawn or a
//! message to a child the session already has, then a wait for that child, and the child's
//! status becomes OpenCode 1.18.30's exact output. Also the permissions OpenCode gives a
//! subagent's session. Used by the OpenCode harness; start at [`plan`].

#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet};

use serde_json::{Value, json};

use super::tools::{CallOutcome, Plan};
use crate::{
    database::ThreadId,
    harness::contract::Request,
    tools::{AgentInput, AgentRequest, AgentSpawn, AgentStatus, Fork},
};

/// OpenCode's default `subagent_depth`; HaaS configures no other.
const DEPTH_LIMIT: u32 = 1;

/// OpenCode's agents by name, each with its permission rules, as `/agent` lists them.
pub(super) struct Agents(HashMap<String, Vec<Value>>);

impl Agents {
    /// Errors: `/agent` answered with something other than a list of named agents.
    pub(super) fn read(list: &Value) -> Result<Self, ()> {
        let agents = list
            .as_array()
            .ok_or_else(|| tracing::error!("OpenCode's agent list is not a list: {list}"))?;
        agents
            .iter()
            .map(|agent| {
                let name = agent["name"].as_str().ok_or_else(|| {
                    tracing::error!("OpenCode listed an agent without a name: {agent}")
                })?;
                let rules = agent["permission"].as_array().cloned().unwrap_or_default();
                Ok((name.to_owned(), rules))
            })
            .collect::<Result<_, ()>>()
            .map(Self)
    }

    /// The permission rules of a session for a subagent of type `agent`, as `task` creates it
    /// for a parent session with no rules of its own: `todowrite` and `task` are denied unless
    /// the agent's own rules mention them.
    ///
    /// # Assumptions
    /// - `agent` is one of these agents: only a `task` call that passed the agent check
    ///   spawns an OpenCode child, on the same OpenCode configuration.
    pub(super) fn session_permission(&self, agent: &str) -> Value {
        let rules = self
            .0
            .get(agent)
            .unwrap_or_else(|| panic!("the subagent type {agent} passed its parent's check"));
        let denies: Vec<Value> = ["todowrite", "task"]
            .into_iter()
            .filter(|permission| !rules.iter().any(|rule| rule["permission"] == *permission))
            .map(|permission| json!({ "permission": permission, "pattern": "*", "action": "deny" }))
            .collect();
        Value::Array(denies)
    }
}

/// How HaaS runs a `task` call made at `depth` in the thread tree. The depth and agent checks
/// fail it at once, as OpenCode does. Otherwise a `task_id` naming one of `children` sends that
/// child the prompt, and anything else spawns a child of the given agent type; OpenCode also
/// starts afresh for a `task_id` it doesn't know.
pub(super) fn plan(
    input: &Value,
    depth: u32,
    agents: &Agents,
    children: &HashSet<ThreadId>,
) -> Plan {
    if depth >= DEPTH_LIMIT {
        return Plan::Done(CallOutcome::Failed(format!(
            "Subagent depth limit reached ({DEPTH_LIMIT}). Increase \"subagent_depth\" to allow \
             nested subagents."
        )));
    }
    let agent = input["subagent_type"].as_str().unwrap_or_default();
    if !agents.0.contains_key(agent) {
        return Plan::Done(CallOutcome::Failed(format!(
            "Unknown agent type: {agent} is not a valid agent type"
        )));
    }
    let prompt = input["prompt"].as_str().unwrap_or_default().to_owned();
    let child = input["task_id"]
        .as_str()
        .and_then(|id| id.parse().ok())
        .map(ThreadId)
        .filter(|child| children.contains(child));
    let request = match child {
        Some(thread) => AgentRequest::Interact {
            thread,
            input: AgentInput::Message {
                text: prompt,
                start_turn: true,
            },
        },
        None => AgentRequest::Spawn(AgentSpawn {
            prompt,
            name: None,
            agent_type: Some(agent.to_owned()),
            fork: Fork::None,
            model: None,
            reasoning_effort: None,
        }),
    };
    Plan::Agent {
        request,
        context: json!({ "description": input["description"] }),
    }
}

/// The request that waits for `child` once the call has started or resumed it.
pub(super) fn wait(child: ThreadId) -> Request {
    Request::Agent(AgentRequest::Wait {
        threads: vec![child],
        timeout_ms: None,
    })
}

/// The call's outcome once `child` stopped running with `status`; `context` is the call's.
///
/// # Assumptions
/// - `status` is not running: a wait reports only threads that stopped.
pub(super) fn finish(child: ThreadId, status: AgentStatus, context: &Value) -> CallOutcome {
    let child = child.0;
    match status {
        AgentStatus::Completed(text) => CallOutcome::Completed {
            output: format!(
                "<task id=\"{child}\" state=\"completed\">\n<task_result>\n{}\n</task_result>\n\
                 </task>",
                text.unwrap_or_default()
            ),
            title: context["description"]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
            metadata: json!({ "sessionId": child.to_string() }),
            attachment: None,
        },
        AgentStatus::Errored(message) => {
            CallOutcome::Failed(format!("Subagent failed (task_id: {child}): {message}"))
        }
        AgentStatus::Interrupted | AgentStatus::Closed => {
            CallOutcome::Failed("Task cancelled".to_owned())
        }
        AgentStatus::Running => panic!("A wait reports only threads that stopped running"),
    }
}
