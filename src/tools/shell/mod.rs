//! Library-backed shell parsing with tool annotations.
//! Matches describe syntax, not commands proven to run or independently executable
//! replacements. The original source and tree preserve control flow and scope.

pub mod ast;
pub mod recognize;

use std::ops::Range;

use anyhow::{Context, Result};
use tree_sitter::{Parser, Tree};

use crate::tools::ToolCall;

#[derive(Clone, Debug)]
pub struct ParsedShell {
    pub source: String,
    pub tree: Tree,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecognizedTool {
    /// Half-open UTF-8 byte range of the command in the original source.
    /// For `cat a`, the recognized command spans `0..5` (the text `cat a`).
    /// Surrounding control flow and parent redirects remain in the tree.
    pub span: Range<usize>,
    pub tool: ToolCall,
}

impl ParsedShell {
    /// Recognize only a single simple command, optionally with an input redirect.
    /// Composite input is rejected as a whole; no child commands are extracted.
    pub fn tools(&self) -> Vec<RecognizedTool> {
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

pub fn parse(source: &str) -> Result<ParsedShell> {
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
