"""Codex 0.159.0's `apply_patch` tool, run inside the workspace by `python3 -c`.

Reads `{"patch", "cwd"}` as JSON on stdin and writes one JSON answer to stdout: `{"error"}` for a
patch Codex rejects before touching any file, with `os_error` when the error ends in an OS
error's text, which the host words as Codex's C library does, or `{"exit_code", "output", "duration_ms"}` once it
applied, as Codex's runtime reports it. Ported from `codex-rs/apply-patch` (`parser.rs`,
`streaming_parser.rs`, `invocation.rs`, `file_update.rs`, `seek_sequence.rs`, `lib.rs`) and the
handler in `codex-rs/core/src/tools/handlers/apply_patch.rs`, with the default file update mode,
which normalizes line endings to LF.
"""

import json
import os
import sys
import time

BEGIN_PATCH = "*** Begin Patch"
END_PATCH = "*** End Patch"
ADD_FILE = "*** Add File: "
DELETE_FILE = "*** Delete File: "
UPDATE_FILE = "*** Update File: "
MOVE_TO = "*** Move to: "
END_OF_FILE = "*** End of File"
CHANGE_CONTEXT = "@@ "
EMPTY_CHANGE_CONTEXT = "@@"
ENVIRONMENT_ID = "*** Environment ID:"
UNEXPECTED_LINE = (
    "Unexpected line found in update hunk: '{}'. Every line should start with ' ' (context "
    "line), '+' (added line), or '-' (removed line)"
)
INVALID_HEADER = (
    "'{}' is not a valid hunk header. Valid hunk headers: '*** Add File: {{path}}', "
    "'*** Delete File: {{path}}', '*** Update File: {{path}}'"
)
# Rust's `char::is_whitespace`, which `str::trim` uses.
WHITESPACE = "".join(
    map(chr, [*range(0x09, 0x0E), 0x20, 0x85, 0xA0, 0x1680, *range(0x2000, 0x200B)])
) + "".join(map(chr, [0x2028, 0x2029, 0x202F, 0x205F, 0x3000]))
PUNCTUATION = {
    code: ascii
    for codes, ascii in (
        ([*range(0x2010, 0x2016), 0x2212], "-"),
        ([0x2018, 0x2019, 0x201A, 0x201B], "'"),
        ([0x201C, 0x201D, 0x201E, 0x201F], '"'),
        ([0xA0, *range(0x2002, 0x200B), 0x202F, 0x205F, 0x3000], " "),
    )
    for code in codes
}


class Rejected(Exception):
    """A patch Codex refuses before applying anything. The message is its whole output, followed
    by `os_error`'s text when it has one."""

    def __init__(self, message, os_error=None):
        super().__init__(message)
        self.os_error = os_error

    def guest_text(self):
        """The whole output, with the OS error as this guest's C library words it."""
        if self.os_error is None:
            return str(self)
        return f"{self}: {os.strerror(self.os_error)} (os error {self.os_error})"


class ParentsFailed(Exception):
    """The missing directories above a file to write could not be created."""


class ParseError(Exception):
    pass


def invalid_patch(message):
    return ParseError(f"invalid patch: {message}")


def invalid_hunk(message, line_number):
    return ParseError(f"invalid hunk at line {line_number}, {message}")


def read_failure(message, error):
    """A rejection for a file that couldn't be read, ending in Rust's `io::Error` display."""
    if isinstance(error, UnicodeDecodeError):
        return Rejected(f"{message}: stream did not contain valid UTF-8")
    return Rejected(message, error.errno)


def trim(text):
    return text.strip(WHITESPACE)


class Chunk:
    def __init__(self, change_context=None):
        self.change_context = change_context
        self.old_lines = []
        self.new_lines = []
        self.is_end_of_file = False

    def empty(self):
        return not self.old_lines and not self.new_lines


class Hunk:
    def __init__(self, kind, path):
        self.kind = kind
        self.path = path
        self.contents = ""
        self.move_path = None
        self.chunks = []

    def affected_path(self):
        """The path the summary names: a move's destination, otherwise the hunk's path."""
        return self.move_path if self.move_path is not None else self.path


class Parser:
    """`StreamingPatchParser` fed the whole patch at once."""

    def __init__(self):
        self.mode = "not_started"
        self.hunk_line_number = 0
        self.hunks = []
        self.environment_id = None
        self.line_number = 0

    def ensure_update_hunk_is_not_empty(self, line):
        last = self.hunks[-1] if self.hunks else None
        if last is None or last.kind != "update":
            return
        if not last.chunks and self.mode == "update":
            raise invalid_hunk(
                f"Update file hunk for path '{last.path}' is empty",
                self.hunk_line_number,
            )
        if last.chunks and last.chunks[-1].empty():
            if line == END_PATCH:
                raise invalid_hunk(
                    "Update hunk does not contain any lines", self.line_number
                )
            raise invalid_hunk(UNEXPECTED_LINE.format(line), self.line_number)

    def header_or_end(self, trimmed):
        if self.mode == "started" and trimmed.startswith(ENVIRONMENT_ID):
            if self.environment_id is not None:
                raise invalid_patch(
                    "apply_patch environment_id cannot be specified more than once"
                )
            environment_id = trim(trimmed[len(ENVIRONMENT_ID) :])
            if not environment_id:
                raise invalid_patch("apply_patch environment_id cannot be empty")
            self.environment_id = environment_id
            return True
        if trimmed == END_PATCH:
            self.ensure_update_hunk_is_not_empty(trimmed)
            self.mode = "ended"
            return True
        for marker, kind in (
            (ADD_FILE, "add"),
            (DELETE_FILE, "delete"),
            (UPDATE_FILE, "update"),
        ):
            if trimmed.startswith(marker):
                self.ensure_update_hunk_is_not_empty(trimmed)
                self.hunks.append(Hunk(kind, trimmed[len(marker) :]))
                self.mode = kind
                if kind == "update":
                    self.hunk_line_number = self.line_number
                return True
        return False

    def feed(self, text):
        lines = text.split("\n")
        for line in lines[:-1]:
            self.line_number += 1
            self.process(line.removesuffix("\r"))
        last = lines[-1]
        if last:
            self.line_number += 1
            if trim(last) == END_PATCH:
                self.ensure_update_hunk_is_not_empty(trim(last))
                self.mode = "ended"
            else:
                self.process(last)
        if self.mode != "ended":
            raise invalid_patch("The last line of the patch must be '*** End Patch'")

    def process(self, line):
        trimmed = trim(line)
        if self.mode == "not_started":
            if trimmed == BEGIN_PATCH:
                self.mode = "started"
                return
            raise invalid_patch("The first line of the patch must be '*** Begin Patch'")
        if self.mode in ("started", "delete"):
            if self.header_or_end(trimmed):
                return
            raise invalid_hunk(INVALID_HEADER.format(trimmed), self.line_number)
        if self.mode == "add":
            if self.header_or_end(trimmed):
                return
            if line.startswith("+"):
                self.hunks[-1].contents += line[1:] + "\n"
                return
            raise invalid_hunk(INVALID_HEADER.format(trimmed), self.line_number)
        if self.mode == "update":
            self.process_update(line)
            return
        if trimmed:
            raise invalid_patch("The last line of the patch must be '*** End Patch'")

    def process_update(self, line):
        update_line = line.rstrip(WHITESPACE)
        if self.header_or_end(update_line):
            return
        hunk = self.hunks[-1]
        chunks = hunk.chunks
        is_context = update_line == EMPTY_CHANGE_CONTEXT or update_line.startswith(
            CHANGE_CONTEXT
        )
        if chunks and chunks[-1].is_end_of_file:
            if not update_line:
                return
            if not is_context:
                raise invalid_hunk(
                    f"Expected update hunk to start with a @@ context marker, got: '{line}'",
                    self.line_number,
                )
        if not chunks and hunk.move_path is None and update_line.startswith(MOVE_TO):
            hunk.move_path = update_line[len(MOVE_TO) :]
            return
        if is_context and chunks and chunks[-1].empty():
            raise invalid_hunk(UNEXPECTED_LINE.format(line), self.line_number)
        if update_line == EMPTY_CHANGE_CONTEXT:
            chunks.append(Chunk())
            return
        if update_line.startswith(CHANGE_CONTEXT):
            chunks.append(Chunk(update_line[len(CHANGE_CONTEXT) :]))
            return
        if update_line == END_OF_FILE:
            if chunks and chunks[-1].empty():
                raise invalid_hunk(
                    "Update hunk does not contain any lines", self.line_number
                )
            if chunks:
                chunks[-1].is_end_of_file = True
            return
        if line == "" or line[0] in " +-":
            if not chunks:
                chunks.append(Chunk())
            chunk = chunks[-1]
            if line == "" or line[0] == " ":
                chunk.old_lines.append(line[1:])
                chunk.new_lines.append(line[1:])
            elif line[0] == "+":
                chunk.new_lines.append(line[1:])
            else:
                chunk.old_lines.append(line[1:])
            return
        if chunks and not chunks[-1].empty():
            raise invalid_hunk(
                f"Expected update hunk to start with a @@ context marker, got: '{line}'",
                self.line_number,
            )
        raise invalid_hunk(UNEXPECTED_LINE.format(line), self.line_number)


def check_boundaries(lines):
    first = trim(lines[0]) if lines else None
    last = trim(lines[-1]) if lines else None
    if first == BEGIN_PATCH and last == END_PATCH:
        return lines
    if first != BEGIN_PATCH:
        raise invalid_patch("The first line of the patch must be '*** Begin Patch'")
    raise invalid_patch("The last line of the patch must be '*** End Patch'")


def parse_patch(patch):
    """Codex's lenient `parse_patch`, which also accepts the patch wrapped in a heredoc."""
    text = trim(patch)
    lines = [line.removesuffix("\r") for line in text.split("\n")]
    if not text:
        lines = []
    try:
        lines = check_boundaries(lines)
    except ParseError:
        heredoc = len(lines) >= 4 and lines[0] in ("<<EOF", "<<'EOF'", '<<"EOF"')
        if not (heredoc and lines[-1].endswith("EOF")):
            raise
        lines = check_boundaries(lines[1:-1])
    parser = Parser()
    parser.feed("\n".join(lines))
    return parser


def normalise(text):
    return trim(text).translate(PUNCTUATION)


def seek_sequence(lines, pattern, start, eof):
    if not pattern:
        return start
    if len(pattern) > len(lines):
        return None
    search_start = len(lines) - len(pattern) if eof else start
    for same in (
        lambda a, b: a == b,
        lambda a, b: a.rstrip(WHITESPACE) == b.rstrip(WHITESPACE),
        lambda a, b: trim(a) == trim(b),
        lambda a, b: normalise(a) == normalise(b),
    ):
        for i in range(search_start, len(lines) - len(pattern) + 1):
            if all(same(lines[i + j], line) for j, line in enumerate(pattern)):
                return i
    return None


def read_text(path):
    with open(path, "rb") as file:
        return file.read().decode("utf-8")


def new_contents(path, chunks):
    """The file's contents after the update, as `derive_new_contents_from_chunks`."""
    try:
        original = read_text(path)
    except (OSError, UnicodeDecodeError) as error:
        raise read_failure(f"Failed to read file to update {path}", error) from None
    lines = original.split("\n")
    if lines[-1] == "":
        lines.pop()
    replacements = []
    index = 0
    for chunk in chunks:
        if chunk.change_context is not None:
            found = seek_sequence(lines, [chunk.change_context], index, False)
            if found is None:
                raise Rejected(
                    f"Failed to find context '{chunk.change_context}' in {path}"
                )
            index = found + 1
        if not chunk.old_lines:
            at = len(lines) - 1 if lines and lines[-1] == "" else len(lines)
            replacements.append((at, 0, chunk.new_lines))
            continue
        pattern = chunk.old_lines
        new_slice = chunk.new_lines
        found = seek_sequence(lines, pattern, index, chunk.is_end_of_file)
        if found is None and pattern[-1] == "":
            pattern = pattern[:-1]
            if new_slice and new_slice[-1] == "":
                new_slice = new_slice[:-1]
            found = seek_sequence(lines, pattern, index, chunk.is_end_of_file)
        if found is None:
            old = "\n".join(chunk.old_lines)
            raise Rejected(f"Failed to find expected lines in {path}:\n{old}")
        replacements.append((found, len(pattern), new_slice))
        index = found + len(pattern)
    replacements.sort(key=lambda replacement: replacement[0])
    for start, old_len, new_segment in reversed(replacements):
        del lines[start : start + old_len]
        lines[start:start] = new_segment
    if not lines or lines[-1] != "":
        lines.append("")
    return "\n".join(lines)


def verify(parser, cwd):
    """Check every hunk against the files as `verify_apply_patch_args` does."""
    targets = set()
    for hunk in parser.hunks:
        path = os.path.join(
            cwd, hunk.path if hunk.kind == "update" else hunk.affected_path()
        )
        if path in targets:
            raise Rejected(f"invalid patch: multiple operations target {path}")
        targets.add(path)
        if hunk.kind == "delete":
            try:
                read_text(path)
            except (OSError, UnicodeDecodeError) as error:
                raise read_failure(f"Failed to read {path}", error) from None
        elif hunk.kind == "update":
            new_contents(path, hunk.chunks)


def write_file(path, contents):
    """Write the file, and if its directory is missing, create it and write again, as
    `write_file_with_missing_parent_retry`."""
    try:
        write_text(path, contents)
    except FileNotFoundError:
        try:
            os.makedirs(os.path.dirname(path), exist_ok=True)
        except OSError:
            raise ParentsFailed from None
        write_text(path, contents)


def write_text(path, contents):
    with open(path, "w", encoding="utf-8", newline="") as file:
        file.write(contents)


def remove_file(path):
    if os.path.isdir(path):
        raise IsADirectoryError
    os.remove(path)


def apply(parser, cwd):
    """Apply the verified hunks in order, returning the summary or the first failure."""
    if not parser.hunks:
        return 1, "No files were modified.\n"
    added, modified, deleted = [], [], []
    for hunk in parser.hunks:
        path = os.path.join(cwd, hunk.path)
        if hunk.kind == "add":
            try:
                write_file(path, hunk.contents)
            except ParentsFailed:
                return 1, f"Failed to create parent directories for {path}\n"
            except OSError:
                return 1, f"Failed to write file {path}\n"
            added.append(hunk.affected_path())
        elif hunk.kind == "delete":
            try:
                remove_file(path)
            except OSError:
                return 1, f"Failed to delete file {path}\n"
            deleted.append(hunk.affected_path())
        else:
            try:
                contents = new_contents(path, hunk.chunks)
            # Verifying read the file moments ago, so only a race with another writer gets here.
            except Rejected as error:
                return 1, f"{error.guest_text()}\n"
            if hunk.move_path is None:
                try:
                    write_text(path, contents)
                except OSError:
                    return 1, f"Failed to write file {path}\n"
            else:
                destination = os.path.join(cwd, hunk.move_path)
                try:
                    write_file(destination, contents)
                except ParentsFailed:
                    return 1, f"Failed to create parent directories for {destination}\n"
                except OSError:
                    return 1, f"Failed to write file {destination}\n"
                try:
                    remove_file(path)
                except OSError:
                    return 1, f"Failed to remove original {path}\n"
            modified.append(hunk.affected_path())
    summary = ["Success. Updated the following files:"]
    summary += [f"A {path}" for path in added]
    summary += [f"M {path}" for path in modified]
    summary += [f"D {path}" for path in deleted]
    return 0, "\n".join(summary) + "\n"


def run(request):
    try:
        parser = parse_patch(request["patch"])
    except ParseError as error:
        return {"error": f"apply_patch verification failed: {error}"}
    if parser.environment_id is not None:
        return {
            "error": "apply_patch environment selection is unavailable for this turn"
        }
    try:
        verify(parser, request["cwd"])
    except Rejected as error:
        answer = {"error": f"apply_patch verification failed: {error}"}
        if error.os_error is not None:
            answer["os_error"] = error.os_error
        return answer
    started = time.monotonic()
    exit_code, output = apply(parser, request["cwd"])
    duration_ms = (time.monotonic() - started) * 1000
    return {"exit_code": exit_code, "output": output, "duration_ms": duration_ms}


if __name__ == "__main__":
    sys.stdout.write(json.dumps(run(json.load(sys.stdin))))
