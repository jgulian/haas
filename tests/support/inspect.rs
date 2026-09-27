//! Direct SQLite reads of workspace tool calls, which production writes but never reads back.

use std::path::Path;

use anyhow::Result;
use haas::database::WorkspaceToolCall;
use rusqlite::Connection;

#[allow(dead_code)]
pub(crate) fn tool_calls(
    path: impl AsRef<Path>,
    workspace_id: &str,
) -> Result<Vec<WorkspaceToolCall>> {
    let connection = Connection::open(path)?;
    let mut statement = connection.prepare(
        "SELECT number, call, analysis, invocation_id FROM workspace_tool_calls WHERE workspace_id = ?1 ORDER BY number",
    )?;
    let rows = statement.query_map([workspace_id], |row| {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, String>(3)?,
        ))
    })?;
    rows.map(|row| {
        let (number, call, analysis, invocation_id) = row?;
        Ok(WorkspaceToolCall {
            invocation_id,
            workspace_id: workspace_id.to_owned(),
            number: u64::try_from(number)?,
            call: serde_json::from_str(&call)?,
            analysis: serde_json::from_str(&analysis)?,
        })
    })
    .collect()
}
