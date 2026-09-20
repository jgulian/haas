//! Command-specific recognizers return an optional tool. Unsupported arguments
//! return None; no unknown argument is discarded.

use std::path::PathBuf;

use super::ast::{Command, Word};
use crate::tools::{FileOffset, ReadFile, ReadFileOptions, WorkspaceOperation};

pub(super) fn tool(command: &Command) -> Option<WorkspaceOperation> {
    let (executable, rest) = command.words.split_first()?;
    let args: Vec<&str> = rest.iter().map(|word| word.value.as_str()).collect();
    let input = command.input.as_ref();

    match executable.value.as_str() {
        "cat" => cat(&args, input),
        "head" => head(&args, input),
        "tail" => tail(&args, input),
        "sed" => sed(&args, input),
        _ => None,
    }
}

fn cat(args: &[&str], input: Option<&Word>) -> Option<WorkspaceOperation> {
    // No flags: single_file rejects options and extra operands.
    let path = single_file(args, input)?;

    Some(WorkspaceOperation::ReadFile(ReadFile {
        path,
        options: ReadFileOptions::default(),
    }))
}

fn head(args: &[&str], input: Option<&Word>) -> Option<WorkspaceOperation> {
    let (count, operands) = count_option(args)?;
    let limit = number(count.unwrap_or("10"))?;
    let path = single_file(operands, input)?;

    Some(WorkspaceOperation::ReadFile(ReadFile {
        path,
        options: ReadFileOptions {
            offset: FileOffset::Start(0),
            limit: Some(limit),
        },
    }))
}

fn tail(args: &[&str], input: Option<&Word>) -> Option<WorkspaceOperation> {
    let (count, operands) = count_option(args)?;
    let count = count.unwrap_or("10");
    let offset = if let Some(count) = count.strip_prefix('+') {
        FileOffset::Start(number(count)?.checked_sub(1)?)
    } else {
        FileOffset::End(-isize::try_from(number(count)?).ok()?)
    };

    let path = single_file(operands, input)?;

    Some(WorkspaceOperation::ReadFile(ReadFile {
        path,
        options: ReadFileOptions {
            offset,
            limit: None,
        },
    }))
}

fn sed(args: &[&str], input: Option<&Word>) -> Option<WorkspaceOperation> {
    let args = args.strip_prefix(&["-n"])?;
    let args = args.strip_prefix(&["-e"]).unwrap_or(args);
    let (expression, operands) = args.split_first()?;

    let selection = expression.strip_suffix('p')?;
    let (first, last) = selection.split_once(',').unwrap_or((selection, selection));

    let first = number(first)?;
    let offset = FileOffset::Start(first.checked_sub(1)?);
    let limit = if last == "$" {
        None
    } else {
        Some(number(last)?.checked_sub(first)?.checked_add(1)?)
    };

    let path = single_file(operands, input)?;

    Some(WorkspaceOperation::ReadFile(ReadFile {
        path,
        options: ReadFileOptions { offset, limit },
    }))
}

/// Accept one file (optionally after --), or a plain stdin redirect.
/// Reject flags, multiple files, stdin-only '-', and file-plus-redirect calls.
fn single_file(args: &[&str], input: Option<&Word>) -> Option<PathBuf> {
    let path = match (args, input) {
        ([] | ["--"], Some(input)) => input.value.as_str(),
        (["--", path], None) if *path != "-" => path,
        ([path], None) if !path.starts_with('-') => path,
        _ => return None,
    };

    if path.is_empty() {
        return None;
    }

    Some(path.into())
}

fn number(value: &str) -> Option<usize> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }

    value.parse().ok()
}

fn count_option<'a>(args: &'a [&'a str]) -> Option<(Option<&'a str>, &'a [&'a str])> {
    let Some((&first, rest)) = args.split_first() else {
        return Some((None, args));
    };

    if matches!(first, "-n" | "--lines") {
        let (&count, rest) = rest.split_first()?;
        return Some((Some(count), rest));
    }

    if let Some(count) = first
        .strip_prefix("--lines=")
        .or_else(|| first.strip_prefix("-n"))
    {
        return Some((Some(count), rest));
    }

    if first.starts_with('-') && first != "--" {
        let count = first.strip_prefix('-')?;
        number(count)?;
        return Some((Some(count), rest));
    }

    Some((None, args))
}
