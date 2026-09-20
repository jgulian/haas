//! Conservative shell recognition for workspace-operation analysis.

mod ast;
mod recognize;

use std::ops::Range;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use tree_sitter::{Parser, Tree};

use crate::tools::WorkspaceOperation;

/// Bump whenever analyzer output can change for a valid input.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct AnalyzerVersion(u32);

impl AnalyzerVersion {
    pub const CURRENT: Self = Self(1);

    pub const fn get(self) -> u32 {
        self.0
    }
}

/// Versioned analysis that never replaces the original operation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceOperationAnalysis {
    version: AnalyzerVersion,
    recognized: Option<RecognizedTool>,
}

impl WorkspaceOperationAnalysis {
    pub const fn version(&self) -> AnalyzerVersion {
        self.version
    }

    pub fn recognized_operation(&self) -> Option<&WorkspaceOperation> {
        self.recognized.as_ref().map(|tool| &tool.tool)
    }
}

#[derive(Clone, Debug)]
struct ParsedShell {
    source: String,
    tree: Tree,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct RecognizedTool {
    /// Half-open UTF-8 byte range in the original source.
    span: Range<usize>,
    tool: WorkspaceOperation,
}

/// Returns no recognition for malformed or unsupported shell syntax.
pub fn analyze(operation: &WorkspaceOperation) -> WorkspaceOperationAnalysis {
    let recognized = match operation {
        WorkspaceOperation::Shell(shell) => parse(&shell.command)
            .ok()
            .and_then(|parsed| parsed.single_tool()),
        WorkspaceOperation::ReadFile(_) | WorkspaceOperation::WriteFile(_) => None,
    };

    WorkspaceOperationAnalysis {
        version: AnalyzerVersion::CURRENT,
        recognized,
    }
}

impl ParsedShell {
    /// Composite input is not recognized as separate child commands.
    #[cfg(test)]
    fn tools(&self) -> Vec<RecognizedTool> {
        self.single_tool().into_iter().collect()
    }

    fn single_tool(&self) -> Option<RecognizedTool> {
        let root = self.tree.root_node();
        if root.has_error() {
            return None;
        }

        let mut cursor = root.walk();
        let mut children = root
            .children(&mut cursor)
            .filter(|node| node.kind() != "comment");
        let statement = children.next()?;
        if children.next().is_some() {
            return None;
        }

        let node = match statement.kind() {
            "command" => statement,
            "redirected_statement" => statement.child_by_field_name("body")?,
            _ => return None,
        };
        let command = ast::command(node, &self.source)?;
        let tool = recognize::tool(&command)?;

        Some(RecognizedTool {
            span: command.span,
            tool,
        })
    }
}

fn parse(source: &str) -> Result<ParsedShell> {
    let mut parser = Parser::new();
    parser.set_language(&tree_sitter_bash::LANGUAGE.into())?;
    let tree = parser
        .parse(source, None)
        .context("Shell parsing was cancelled")?;
    Ok(ParsedShell {
        source: source.to_owned(),
        tree,
    })
}

#[cfg(test)]
#[path = "../../../tests/autogen/shell.rs"]
mod tests;
