//! Direct SQLite access for assertions on state that the production API no longer exposes
//! (tool invocations and tool calls are write-and-forget from the application's perspective).

use std::path::Path;

use anyhow::Result;
use haas::database::{ToolInvocationRecord, WorkspaceToolCall};
use rusqlite::Connection;

#[allow(dead_code)]
pub(crate) fn tool_invocations(
    path: impl AsRef<Path>,
    thread_id: &str,
) -> Result<Vec<ToolInvocationRecord>> {
    let connection = Connection::open(path)?;
    let mut statement = connection.prepare(
        "SELECT id, input, preparation, outcome FROM tool_invocations WHERE thread_id = ?1 ORDER BY rowid",
    )?;
    let rows = statement.query_map([thread_id], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, Option<String>>(2)?,
            row.get::<_, Option<String>>(3)?,
        ))
    })?;
    rows.map(|row| {
        let (id, input, preparation, outcome) = row?;
        Ok(ToolInvocationRecord {
            id,
            thread_id: thread_id.to_owned(),
            input: serde_json::from_str(&input)?,
            preparation: preparation
                .map(|value| serde_json::from_str(&value))
                .transpose()?,
            outcome: outcome
                .map(|value| serde_json::from_str(&value))
                .transpose()?,
        })
    })
    .collect()
}

#[allow(dead_code)]
pub(crate) fn tool_calls(
    path: impl AsRef<Path>,
    workspace_id: &str,
) -> Result<Vec<WorkspaceToolCall>> {
    let connection = Connection::open(path)?;
    let mut statement = connection.prepare(
        "SELECT number, call, analysis, committed, invocation_id FROM workspace_tool_calls WHERE workspace_id = ?1 ORDER BY number",
    )?;
    let rows = statement.query_map([workspace_id], |row| {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, bool>(3)?,
            row.get::<_, String>(4)?,
        ))
    })?;
    rows.map(|row| {
        let (number, call, analysis, committed, invocation_id) = row?;
        Ok(WorkspaceToolCall {
            invocation_id,
            workspace_id: workspace_id.to_owned(),
            number: u64::try_from(number)?,
            call: serde_json::from_str(&call)?,
            analysis: serde_json::from_str(&analysis)?,
            committed,
        })
    })
    .collect()
}
