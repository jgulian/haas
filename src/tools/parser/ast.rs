//! Small adapters over Tree-sitter's Bash syntax tree. No shell grammar lives here.

use std::ops::Range;

use tree_sitter::Node;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Word {
    /// Literal text after removing shell quotes/escapes, without expansion.
    /// In `cat 'a b'`, the second word's value is `a b` (no quote characters).
    pub(super) value: String,
    /// Half-open UTF-8 byte range in the original source, including quotes.
    /// In `cat 'a b'`, the second word spans `4..9`; slicing it yields `'a b'`.
    pub(super) span: Range<usize>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Command {
    /// Half-open UTF-8 byte range of this command's Tree-sitter node.
    /// In `cat a && head b`, `cat a` spans `0..5`. A redirect represented by a
    /// parent node is outside this range; this is not a standalone rewrite range.
    pub(super) span: Range<usize>,
    /// Executable followed by literal arguments; redirects are excluded.
    /// `head -n 3 'a b'` has values `["head", "-n", "3", "a b"]`.
    pub(super) words: Vec<Word>,
    /// File supplying stdin through a plain `<` redirect, if present.
    /// `cat < 'a b'` has words `["cat"]` and input value `a b` (span `6..11`).
    /// `cat 'a b'` instead has two words and `input: None`.
    pub(super) input: Option<Word>,
}

/// Extract literal argv and an optional plain input redirect from one command.
/// The full tree retains surrounding pipelines, branches, assignments and scopes.
pub(super) fn command(node: Node<'_>, source: &str) -> Option<Command> {
    if node.kind() != "command" || node.has_error() {
        return None;
    }
    let mut command = Command {
        span: node.byte_range(),
        words: Vec::new(),
        input: None,
    };
    let mut cursor = node.walk();
    for child in node.named_children(&mut cursor) {
        if child.kind() == "file_redirect" {
            input_redirect(child, source, &mut command)?;
        } else {
            command.words.push(literal(child, source)?);
        }
    }
    if let Some(parent) = node.parent().filter(|p| p.kind() == "redirected_statement") {
        let mut cursor = parent.walk();
        for redirect in parent.children_by_field_name("redirect", &mut cursor) {
            input_redirect(redirect, source, &mut command)?;
        }
    }
    Some(command)
}

fn input_redirect(node: Node<'_>, source: &str, command: &mut Command) -> Option<()> {
    if node.kind() != "file_redirect"
        || node.child_by_field_name("descriptor").is_some()
        || command.input.is_some()
    {
        return None;
    }
    let destination = node.child_by_field_name("destination")?;
    if source[node.start_byte()..destination.start_byte()].trim() != "<" {
        return None;
    }
    command.input = Some(literal(destination, source)?);
    Some(())
}

fn literal(node: Node<'_>, source: &str) -> Option<Word> {
    fn is_literal(node: Node<'_>, source: &str) -> bool {
        match node.kind() {
            "raw_string" | "string_content" | "number" => true,
            // Globbing/tilde/brace syntax can be embedded in Tree-sitter word nodes.
            "word" => !source[node.byte_range()].contains(['*', '?', '[', '~', '{', '}']),
            "command_name" | "concatenation" | "string" => {
                let mut cursor = node.walk();
                node.named_children(&mut cursor)
                    .all(|child| is_literal(child, source))
            }
            _ => false,
        }
    }

    if node.has_error() || !is_literal(node, source) {
        return None;
    }
    let words = shlex::split(&source[node.byte_range()])?;
    if words.len() != 1 || words[0].contains('\0') {
        return None;
    }
    Some(Word {
        value: words.into_iter().next()?,
        span: node.byte_range(),
    })
}
