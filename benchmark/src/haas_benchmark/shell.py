"""Bash-compatible AST decomposition, not execution or shell expansion."""

from pathlib import PurePosixPath
from typing import TypedDict

import bashlex
from bashlex.ast import node as AstNode
from bashlex.errors import ParsingError


class SourceLocation(TypedDict, total=False):
    text: str
    span: list[int]


class Command(SourceLocation):
    executable: str | None
    words: list[str]
    assignments: list[str]
    context: list[str]


class Operator(TypedDict):
    operator: str
    span: list[int]


class Redirect(TypedDict):
    text: str
    span: list[int]


class Structure(TypedDict):
    kind: str
    span: list[int]


class AnalysisMetadata(TypedDict, total=False):
    parser: str
    error: str
    dialect_note: str
    shell_argv: list[str]


class ShellAnalysis(AnalysisMetadata):
    shell: str | None
    status: str
    commands: list[Command]
    operators: list[Operator]
    redirects: list[Redirect]
    structures: list[Structure]


def decompose(source: str, shell: str | None = None) -> ShellAnalysis:
    result: ShellAnalysis = {
        "parser": "bashlex",
        "shell": shell,
        "status": "parsed",
        "commands": [],
        "operators": [],
        "redirects": [],
        "structures": [],
    }

    if shell and PurePosixPath(shell).name not in {"bash", "sh", "zsh", "dash", "ksh"}:
        return {**result, "status": "unsupported_shell", "error": shell}

    result["dialect_note"] = (
        "Bash-compatible syntax only; actual shell and runtime expansions may differ"
    )

    def visit(node, ancestors=()):
        kind = node.kind
        if kind == "command":
            words = [p for p in node.parts if p.kind == "word"]
            result["commands"].append(
                {
                    "text": source[node.pos[0] : node.pos[1]],
                    "span": list(node.pos),
                    "executable": words[0].word if words else None,
                    "words": [p.word for p in words],
                    "assignments": [
                        p.word for p in node.parts if p.kind == "assignment"
                    ],
                    "context": list(ancestors),
                }
            )
        elif kind in {"operator", "pipe"}:
            result["operators"].append(
                {"operator": source[node.pos[0] : node.pos[1]], "span": list(node.pos)}
            )
        elif kind == "redirect":
            result["redirects"].append(
                {"text": source[node.pos[0] : node.pos[1]], "span": list(node.pos)}
            )
        elif kind in {
            "pipeline",
            "compound",
            "commandsubstitution",
            "processsubstitution",
            "function",
            "if",
            "for",
            "while",
            "until",
        }:
            result["structures"].append({"kind": kind, "span": list(node.pos)})

        for value in vars(node).values():
            children = value if isinstance(value, list) else [value]
            for child in children:
                if isinstance(child, AstNode):
                    visit(child, ancestors + (kind,))

    if all(
        not line.strip() or line.lstrip().startswith("#")
        for line in source.splitlines()
    ):
        return result

    try:
        for root in bashlex.parse(source):
            visit(root)
    except (
        ParsingError,
        NotImplementedError,
        ValueError,
        RecursionError,
        AttributeError,
    ) as error:
        result["status"] = "parse_error"
        result["error"] = str(error)
        # Partial trees must not contribute to successful-command statistics.
        result["commands"] = []
        result["operators"] = []
        result["redirects"] = []
        result["structures"] = []

    return result


def decompose_command(command: object, shell: str | None = None) -> ShellAnalysis:
    """Preserve exec-style argv, and unwrap explicit shell -c invocations."""
    if isinstance(command, str):
        return decompose(command, shell)

    if (
        not isinstance(command, list)
        or not command
        or not all(isinstance(x, str) for x in command)
    ):
        return {
            "status": "unsupported_arguments",
            "shell": shell,
            "commands": [],
            "operators": [],
            "redirects": [],
            "structures": [],
            "error": "expected command string or nonempty string argv",
        }

    executable = PurePosixPath(command[0]).name
    if executable in {"bash", "sh", "zsh", "dash", "ksh"}:
        for index, argument in enumerate(command[1:], 1):
            if (
                argument.startswith("-")
                and not argument.startswith("--")
                and "c" in argument
            ):
                if index + 1 < len(command):
                    result = decompose(command[index + 1], command[0])
                    result["shell_argv"] = command
                    return result
                break

        return {
            "status": "unsupported_arguments",
            "shell": shell,
            "commands": [],
            "operators": [],
            "redirects": [],
            "structures": [],
            "error": "shell argv has no inline -c script",
        }

    return {
        "status": "parsed",
        "parser": "argv",
        "shell": None,
        "commands": [
            {
                "executable": command[0],
                "words": command,
                "context": [],
                "assignments": [],
            }
        ],
        "operators": [],
        "redirects": [],
        "structures": [],
    }
