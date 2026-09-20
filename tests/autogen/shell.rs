use super::*;
use crate::tools::{
    FileOffset, ReadFile, ReadFileOptions, Shell, ShellOptions, WorkspaceOperation,
};

fn shell(command: &str) -> WorkspaceOperation {
    WorkspaceOperation::Shell(Shell {
        command: command.into(),
        options: ShellOptions::default(),
    })
}

fn read(matched: &RecognizedTool) -> &ReadFile {
    let WorkspaceOperation::ReadFile(read) = &matched.tool else {
        panic!("expected ReadFile, got {:?}", matched.tool);
    };
    read
}

#[test]
fn recognizes_complete_single_file_reads() {
    let cases = [
        ("cat file", FileOffset::Start(0), None, "file"),
        ("cat -- '-file'", FileOffset::Start(0), None, "-file"),
        ("cat < 'a b'", FileOffset::Start(0), None, "a b"),
        ("< file cat", FileOffset::Start(0), None, "file"),
        ("head file", FileOffset::Start(0), Some(10), "file"),
        ("head -n 3 file", FileOffset::Start(0), Some(3), "file"),
        ("head -n0 file", FileOffset::Start(0), Some(0), "file"),
        ("head --lines=3 file", FileOffset::Start(0), Some(3), "file"),
        ("head --lines 3 file", FileOffset::Start(0), Some(3), "file"),
        ("head -3 <file", FileOffset::Start(0), Some(3), "file"),
        ("tail file", FileOffset::End(-10), None, "file"),
        ("tail -n 3 file", FileOffset::End(-3), None, "file"),
        ("tail -n0 file", FileOffset::End(0), None, "file"),
        ("tail -n +3 file", FileOffset::Start(2), None, "file"),
        ("sed -n '2,4p' file", FileOffset::Start(1), Some(3), "file"),
        ("sed -n '2p' file", FileOffset::Start(1), Some(1), "file"),
        ("sed -n '2,$p' file", FileOffset::Start(1), None, "file"),
        (
            "sed -n -e '2,4p' -- '-file'",
            FileOffset::Start(1),
            Some(3),
            "-file",
        ),
    ];

    for (source, offset, limit, path) in cases {
        let parsed = parse(source).unwrap();
        assert_eq!(parsed.source, source);
        let tools = parsed.tools();
        assert_eq!(tools.len(), 1, "{source}");
        let read = read(&tools[0]);
        assert_eq!(read.path.to_str(), Some(path), "{source}");
        assert_eq!(read.options.offset, offset, "{source}");
        assert_eq!(read.options.limit, limit, "{source}");
    }
}

#[test]
fn literal_quotes_escapes_and_byte_spans_are_preserved() {
    let source = "cat 'é 'a\\ b\" c\"";
    let parsed = parse(source).unwrap();
    let command = ast::command(parsed.tree.root_node().named_child(0).unwrap(), source).unwrap();
    assert_eq!(command.words[1].value, "é a b c");
    assert_eq!(&source[command.words[1].span.clone()], "'é 'a\\ b\" c\"");

    for (source, path) in [
        (r#"cat '$(not-executed); *'"#, "$(not-executed); *"),
        (r#"cat "a\$b\`c\\d\"e\q""#, "a$b`c\\d\"e\\q"),
        (r#"cat a\;b"#, "a;b"),
    ] {
        assert_eq!(
            read(&parse(source).unwrap().tools()[0]).path.to_str(),
            Some(path)
        );
    }
}

#[test]
fn unsupported_commands_and_options_never_become_reads() {
    for source in [
        "",
        "cat",
        "cat -",
        "cat ''",
        "cat a b",
        "cat -n a",
        "cat --help",
        "cat -n",
        "cat --number a",
        "cat a -n",
        "cat -n < a",
        "cat a < b",
        "head -c 3 file",
        "head -n -3 file",
        "head -n file",
        "head -q file",
        "tail -f file",
        "tail -n +0 file",
        "tail -n -3 file",
        "sed -i 's/a/b/' file",
        "sed -n '4,2p' file",
        "sed -n '0p' file",
        "sed -n '2p;4p' file",
        "sed -n '/match/p' file",
        "sed -n '2,4p' a b",
        "sed -n -e '2p' -e '4p' file",
        "read file",
        "env cat file",
        "X=value cat file",
        "sudo cat file",
        "sh -c 'cat file'",
        "python file",
        "head -n 999999999999999999999999999999 file",
        "tail -n 999999999999999999999999999999 file",
    ] {
        let parsed = parse(source).unwrap();
        assert!(parsed.tools().is_empty(), "{source:?}");
        assert_eq!(parsed.source, source);
    }
}

#[test]
fn composite_inputs_are_rejected_without_extracting_children() {
    for source in [
        "cat a | head -n 2",
        "cat a && head b",
        "cat a || head b",
        "cat a; head b",
        "cat a\nhead b",
        "cat a & head b",
        "cat a &",
        "(cat a)",
        "{ cat a; head b; }",
        "if true; then cat a; fi",
        "for f in a b; do cat file; done",
        "f() { cat a; }",
        "cat \"$(head -n 1 manifest)\"",
        "cat <(head a)",
        "unknown x; cat a",
    ] {
        let parsed = parse(source).unwrap();
        assert!(parsed.tools().is_empty(), "{source:?}");
        assert_eq!(parsed.source, source);
    }
}

#[test]
fn dynamic_words_redirect_effects_and_syntax_errors_are_not_reads() {
    for source in [
        "cat $FILE",
        "cat \"$FILE\"",
        "cat *.rs",
        "cat ~/file",
        "cat {a,b}",
        "cat file > out",
        "cat file 2>&1",
        "cat < a < b",
        "cat 0<file",
        "cat <<'EOF'\nbody\nEOF",
        "cat 'unfinished",
        "cat \"unfinished",
        "cat a\0b",
    ] {
        assert!(parse(source).unwrap().tools().is_empty(), "{source:?}");
    }
    assert_eq!(parse("cat a # comment\n").unwrap().tools().len(), 1);
}

#[test]
fn analysis_is_versioned_and_recognizes_supported_shell() {
    let analysis = analyze(&shell("cat file"));

    assert_eq!(analysis.version(), AnalyzerVersion::CURRENT);
    assert_eq!(analysis.version().get(), 1);
    assert_eq!(
        analysis.recognized_operation(),
        Some(&WorkspaceOperation::ReadFile(ReadFile {
            path: "file".into(),
            options: ReadFileOptions::default(),
        }))
    );
}

#[test]
fn analysis_is_total_for_unrecognized_malformed_and_non_shell_operations() {
    let read = WorkspaceOperation::ReadFile(ReadFile {
        path: "file".into(),
        options: ReadFileOptions::default(),
    });

    for operation in [shell("unknown file"), shell("cat 'unfinished"), read] {
        let analysis = analyze(&operation);
        assert_eq!(analysis.version().get(), 1);
        assert_eq!(analysis.recognized_operation(), None);
    }
}
