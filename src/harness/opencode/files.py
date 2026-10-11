"""OpenCode 1.18.30's `read`, `write`, `edit` and `apply_patch` tools, run inside the workspace
by `python3 -c`.

Reads `{"tool", "args", "directory", "worktree", "loaded"}` as JSON on stdin and writes one JSON
answer to stdout: `{"output", "metadata"}`, or `{"error"}` with the message OpenCode fails the
call with. `loaded` names the instruction files earlier reads already attached. Ported from
`packages/opencode/src/tool/{read,write,edit,apply_patch}.ts`, `src/patch/index.ts`,
`src/util/bom.ts` and `src/session/instruction.ts`.

Text files only: `read` does not attach images or PDFs, which OpenCode's binary check rejects.
There is no formatter or LSP in the workspace, so no output carries diagnostics. JavaScript
counts string lengths in UTF-16 units; `read` does too, where its output depends on it.
"""

import difflib
import errno
import json
import os
import re
import stat
import sys
from contextlib import contextmanager

DEFAULT_READ_LIMIT = 2000
MAX_LINE_LENGTH = 2000
MAX_LINE_SUFFIX = f"... (line truncated to {MAX_LINE_LENGTH} chars)"
MAX_BYTES = 50 * 1024
SAMPLE_BYTES = 4096
BINARY_EXTENSIONS = {
    ".zip", ".tar", ".gz", ".exe", ".dll", ".so", ".class", ".jar", ".war", ".7z", ".doc",
    ".docx", ".xls", ".xlsx", ".ppt", ".pptx", ".odt", ".ods", ".odp", ".bin", ".dat", ".obj",
    ".o", ".a", ".lib", ".wasm", ".pyc", ".pyo",
}  # fmt: skip
INSTRUCTION_FILES = ("AGENTS.md", "CLAUDE.md")
# JavaScript's whitespace, which `trim()` and `\s` use.
JS_WHITESPACE = (
    "\t\n\x0b\x0c\r \xa0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009"
    "\u200a\u2028\u2029\u202f\u205f\u3000\ufeff"
)
JS_SPACE = "[" + re.escape(JS_WHITESPACE) + "]"
BOM = "\ufeff"
EMPTY_OLD_STRING = (
    "oldString cannot be empty when editing an existing file. Provide the exact text to "
    "replace, or use write for an intentional full-file replacement."
)
IDENTICAL = "No changes to apply: oldString and newString are identical."


# The tag Effect's Node file system gives each errno (`handleErrnoException`); any other is
# `Unknown`.
EFFECT_TAGS = {
    errno.ENOENT: "NotFound",
    errno.EACCES: "PermissionDenied",
    errno.EEXIST: "AlreadyExists",
    errno.EISDIR: "BadResource",
    errno.ENOTDIR: "BadResource",
    errno.EBUSY: "Busy",
    errno.ELOOP: "BadResource",
}
# libuv's descriptions, which Node's error messages use.
LIBUV_DESCRIPTIONS = {
    errno.ENOENT: "no such file or directory",
    errno.EACCES: "permission denied",
    errno.EPERM: "operation not permitted",
    errno.ENOTDIR: "not a directory",
    errno.ELOOP: "too many symbolic links encountered",
    errno.ENAMETOOLONG: "name too long",
    errno.EIO: "i/o error",
}


class ToolError(Exception):
    """A call OpenCode fails; the message is what the model sees."""


class FileSystemFailure(ToolError):
    """A failed call to Effect's file system, worded as Effect words it."""

    def __init__(self, error, method, path):
        tag = EFFECT_TAGS.get(error.errno, "Unknown")
        super().__init__(f"{tag}: FileSystem.{method} ({path})")
        self.errno = error.errno


@contextmanager
def file_system(method, path):
    """Fails what fails inside as Effect's file system `method` on `path` fails."""
    try:
        yield
    except OSError as error:
        raise FileSystemFailure(error, method, path) from None


def main():
    request = json.load(sys.stdin)
    tools = {"read": read, "write": write, "edit": edit, "apply_patch": apply_patch}
    try:
        answer = tools[request["tool"]](request)
    except ToolError as error:
        answer = {"error": str(error)}
    except OSError as error:
        answer = {"error": str(error)}
    sys.stdout.write(json.dumps(answer))


def trim(text):
    return text.strip(JS_WHITESPACE)


def utf16_length(text):
    return len(text.encode("utf-16-le", "surrogatepass")) // 2


def utf16_prefix(text, units):
    return text.encode("utf-16-le", "surrogatepass")[: 2 * units].decode(
        "utf-16-le", "surrogatepass"
    )


def resolve(directory, path):
    """Node's `path.resolve(directory, path)`."""
    return os.path.normpath(os.path.join(directory, path))


def absolute(directory, path):
    """An absolute path as given, or a relative one joined to the directory, as the tools do."""
    return path if os.path.isabs(path) else resolve(directory, path)


def relative(worktree, path):
    return os.path.relpath(path, worktree)


def split_bom(text):
    if text.startswith(BOM):
        return True, text[1:]
    return False, text


def join_bom(text, bom):
    text = split_bom(text)[1]
    return BOM + text if bom else text


def read_bom(path):
    """`Bom.readFile`: the file's text and whether it starts with a byte order mark."""
    with file_system("readFile", path), open(path, "rb") as file:
        return split_bom(file.read().decode("utf-8", "replace"))


def write_with_dirs(path, text):
    """`FSUtil.writeWithDirs`: write the file in place, and if its directory is missing, create
    it and write again."""
    try:
        write_file(path, text)
    except FileSystemFailure as failure:
        if failure.errno != errno.ENOENT:
            raise
        directory = os.path.dirname(path)
        with file_system("makeDirectory", directory):
            os.makedirs(directory, exist_ok=True)
        write_file(path, text)


def write_file(path, text):
    """Node's `writeFile`, which truncates the file and writes it in place."""
    with (
        file_system("writeFile", path),
        open(path, "w", encoding="utf-8", newline="") as file,
    ):
        file.write(text)


def unified_diff(path, old, new):
    """The edit diff OpenCode's UI shows; only metadata, so `difflib` stands in for `jsdiff`."""
    lines = difflib.unified_diff(
        old.splitlines(keepends=True), new.splitlines(keepends=True), path, path
    )
    return trim_diff(f"Index: {path}\n{'=' * 67}\n" + "".join(lines))


def count_changes(old, new):
    additions = deletions = 0
    for line in difflib.ndiff(old.splitlines(), new.splitlines()):
        additions += line.startswith("+ ")
        deletions += line.startswith("- ")
    return additions, deletions


def trim_diff(diff):
    lines = diff.split("\n")

    def is_content(line):
        return line[:1] in ("+", "-", " ") and not line.startswith(("---", "+++"))

    indents = [
        len(line[1:]) - len(line[1:].lstrip(JS_WHITESPACE))
        for line in lines
        if is_content(line) and trim(line[1:])
    ]
    least = min(indents, default=0)
    if least == 0:
        return diff
    return "\n".join(
        line[0] + line[1 + least :] if is_content(line) else line for line in lines
    )


# read


def read(request):
    args = request["args"]
    path = absolute(request["directory"], args["filePath"])
    limit = args.get("limit")
    limit = DEFAULT_READ_LIMIT if limit is None else limit
    offset = args.get("offset") or 1
    try:
        mode = os.stat(path).st_mode
    except FileNotFoundError:
        raise ToolError(missing(path)) from None
    except OSError as error:
        raise FileSystemFailure(error, "stat", path) from None
    if stat.S_ISDIR(mode):
        return read_directory(path, offset, limit)

    with file_system("open", path), open(path, "rb") as file:
        sample = file.read(SAMPLE_BYTES)
    if is_binary(path, sample):
        raise ToolError(f"Cannot read binary file: {path}")
    loaded = instructions(request, path)
    with file_system("open", path), open(path, "rb") as file:
        text = file.read().decode("utf-8", "replace")
    raw, count, cut, more = read_lines(split_bom(text)[1], offset, limit)
    if count < offset and not (count == 0 and offset == 1):
        raise ToolError(
            f"Offset {offset} is out of range for this file ({count} lines)"
        )

    output = f"<path>{path}</path>\n<type>file</type>\n<content>\n"
    output += "\n".join(f"{index + offset}: {line}" for index, line in enumerate(raw))
    last = offset + len(raw) - 1
    if cut:
        output += (
            f"\n\n(Output capped at {MAX_BYTES // 1024} KB. Showing lines {offset}-{last}. "
            f"Use offset={last + 1} to continue.)"
        )
    elif more:
        output += f"\n\n(Showing lines {offset}-{last} of {count}. Use offset={last + 1} to continue.)"
    else:
        output += f"\n\n(End of file - total {count} lines)"
    output += "\n</content>"
    if loaded:
        reminders = "\n\n".join(content for _, content in loaded)
        output += f"\n\n<system-reminder>\n{reminders}\n</system-reminder>"
    truncated = more or cut
    return {
        "output": output,
        "metadata": {
            "preview": "\n".join(raw[:20]),
            "truncated": truncated,
            "loaded": [found for found, _ in loaded],
            "display": {
                "type": "file",
                "path": path,
                "text": "\n".join(raw),
                "lineStart": offset,
                "lineEnd": last,
                "totalLines": count,
                "truncated": truncated,
            },
        },
    }


def missing(path):
    directory, base = os.path.split(path)
    try:
        entries = os.listdir(directory)
    except OSError:
        entries = []
    similar = [
        os.path.join(directory, entry)
        for entry in entries
        if base.lower() in entry.lower() or entry.lower() in base.lower()
    ][:3]
    if similar:
        suggestions = "\n".join(similar)
        return f"File not found: {path}\n\nDid you mean one of these?\n{suggestions}"
    return f"File not found: {path}"


def collation_key(name):
    """An approximation of `localeCompare`: punctuation, then digits, then letters, ignoring
    case before preferring lowercase."""
    return [
        (
            0 if not char.isalnum() else 1 if char.isdigit() else 2,
            char.casefold(),
            char.isupper(),
        )
        for char in name
    ]


def read_directory(path, offset, limit):
    entries = []
    try:
        scan = os.scandir(path)
    # `FSUtil.readDirectoryEntries` wraps Node's error in its own.
    except OSError as error:
        code = errno.errorcode.get(error.errno, "UNKNOWN")
        description = LIBUV_DESCRIPTIONS.get(
            error.errno, os.strerror(error.errno).lower()
        )
        raise ToolError(
            "Filesystem operation failed: readDirectoryEntries: "
            f"{code}: {description}, scandir '{path}'"
        ) from None
    with scan:
        for entry in scan:
            directory = (
                entry.is_dir()
                if entry.is_symlink()
                else entry.is_dir(follow_symlinks=False)
            )
            entries.append(entry.name + "/" if directory else entry.name)
    entries.sort(key=collation_key)
    start = offset - 1
    shown = entries[start : start + limit]
    truncated = start + len(shown) < len(entries)
    if truncated:
        footer = (
            f"\n(Showing {len(shown)} of {len(entries)} entries. Use 'offset' parameter to read "
            f"beyond entry {offset + len(shown)})"
        )
    else:
        footer = f"\n({len(entries)} entries)"
    output = "\n".join(
        [
            f"<path>{path}</path>",
            "<type>directory</type>",
            "<entries>",
            "\n".join(shown),
            footer,
        ]
        + ["</entries>"]
    )
    return {
        "output": output,
        "metadata": {
            "preview": "\n".join(shown[:20]),
            "truncated": truncated,
            "loaded": [],
            "display": {
                "type": "directory",
                "path": path,
                "entries": shown,
                "offset": offset,
                "totalEntries": len(entries),
                "truncated": truncated,
            },
        },
    }


def is_binary(path, sample):
    if os.path.splitext(path)[1].lower() in BINARY_EXTENSIONS:
        return True
    if not sample:
        return False
    if 0 in sample:
        return True
    unprintable = sum(1 for byte in sample if byte < 9 or 13 < byte < 32)
    return unprintable / len(sample) > 0.3


def read_lines(text, offset, limit):
    """The lines shown from `offset`, how many lines were counted, and whether the byte cap cut
    the output or more lines follow. Lines end at `\\n`, `\\r\\n` or `\\r`."""
    lines = re.split(r"\r\n|\r|\n", text)
    if lines[-1] == "":
        lines.pop()
    raw = []
    size = count = 0
    cut = more = False
    for line in lines:
        count += 1
        if count < offset:
            continue
        if len(raw) >= limit:
            more = True
            continue
        if utf16_length(line) > MAX_LINE_LENGTH:
            line = utf16_prefix(line, MAX_LINE_LENGTH) + MAX_LINE_SUFFIX
        added = len(line.encode("utf-8", "surrogatepass")) + (1 if raw else 0)
        if size + added > MAX_BYTES:
            cut = more = True
            break
        raw.append(line)
        size += added
    return raw, count, cut, more


def instructions(request, path):
    """Instruction files in the directories between the file and the session directory that no
    earlier read attached, as `Instruction.resolve` finds them."""
    root = os.path.normpath(request["directory"])
    target = os.path.normpath(path)
    loaded = set(request["loaded"])
    found = []
    current = os.path.dirname(target)
    while current.startswith(root) and current != root:
        candidate = next(
            (
                os.path.join(current, name)
                for name in INSTRUCTION_FILES
                if os.path.exists(os.path.join(current, name))
            ),
            None,
        )
        if candidate and candidate != target and candidate not in loaded:
            loaded.add(candidate)
            try:
                with open(candidate, encoding="utf-8", errors="replace") as file:
                    content = file.read()
            except OSError:
                content = ""
            if content:
                found.append((candidate, f"Instructions from: {candidate}\n{content}"))
        current = os.path.dirname(current)
    return found


# write


def write(request):
    args = request["args"]
    path = absolute(request["directory"], args["filePath"])
    exists = os.path.exists(path)
    old_bom, _ = read_bom(path) if exists else (False, "")
    new_bom, content = split_bom(args["content"])
    write_with_dirs(path, join_bom(content, old_bom or new_bom))
    return {
        "output": "Wrote file successfully.",
        "metadata": {"diagnostics": {}, "filepath": path, "exists": exists},
    }


# edit


def edit(request):
    args = request["args"]
    if not args["filePath"]:
        raise ToolError("filePath is required")
    old_string = args["oldString"]
    new_string = args["newString"]
    if old_string == new_string:
        raise ToolError(IDENTICAL)
    path = absolute(request["directory"], args["filePath"])

    if old_string == "":
        if os.path.exists(path):
            raise ToolError(EMPTY_OLD_STRING)
        bom, new = split_bom(new_string)
        write_with_dirs(path, join_bom(new, bom))
        return edited(path, "", new)

    if not os.path.exists(path):
        raise ToolError(f"File {path} not found")
    if os.path.isdir(path):
        raise ToolError(f"Path is a directory, not a file: {path}")
    old_bom, old = read_bom(path)
    ending = "\r\n" if "\r\n" in old else "\n"

    def with_ending(text):
        text = text.replace("\r\n", "\n")
        return text if ending == "\n" else text.replace("\n", "\r\n")

    new_bom, new = split_bom(
        replace(
            old,
            with_ending(old_string),
            with_ending(new_string),
            args.get("replaceAll"),
        )
    )
    write_with_dirs(path, join_bom(new, old_bom or new_bom))
    return edited(path, old.replace("\r\n", "\n"), new.replace("\r\n", "\n"))


def edited(path, old, new):
    diff = unified_diff(path, old, new)
    additions, deletions = count_changes(old, new)
    filediff = {
        "file": path,
        "patch": diff,
        "additions": additions,
        "deletions": deletions,
    }
    return {
        "output": "Edit applied successfully.",
        "metadata": {"diagnostics": {}, "diff": diff, "filediff": filediff},
    }


def replace(content, old, new, replace_all):
    if old == new:
        raise ToolError(IDENTICAL)
    if old == "":
        raise ToolError(EMPTY_OLD_STRING)
    not_found = True
    for replacer in REPLACERS:
        for search in replacer(content, old):
            index = content.find(search)
            if index == -1:
                continue
            not_found = False
            if disproportionate(search, old):
                raise ToolError(
                    "Refusing replacement because the matched span is much larger than "
                    "oldString. Re-read the file and provide the full exact oldString for the "
                    "intended replacement."
                )
            if replace_all:
                return replace_every(content, search, new)
            if index != content.rfind(search):
                continue
            return content[:index] + new + content[index + len(search) :]
    if not_found:
        raise ToolError(
            "Could not find oldString in the file. It must match exactly, including whitespace, "
            "indentation, and line endings."
        )
    raise ToolError(
        "Found multiple matches for oldString. Provide more surrounding context to make the "
        "match unique."
    )


def replace_every(content, search, replacement):
    """JavaScript's `content.replaceAll(search, replacement)`, which expands `$$`, `$&`, `` $` ``
    and `$'` in the replacement."""
    out = []
    start = 0
    while True:
        index = content.find(search, start)
        if index == -1:
            break
        out.append(content[start:index])
        substitution = {
            "$": "$",
            "&": search,
            "`": content[:index],
            "'": content[index + len(search) :],
        }
        out.append(
            re.sub(
                r"\$([$&`'])",
                lambda match, table=substitution: table[match.group(1)],
                replacement,
            )
        )
        start = index + len(search)
        if not search:
            if start < len(content):
                out.append(content[start])
            start += 1
            if start > len(content):
                break
    out.append(content[start:])
    return "".join(out)


def disproportionate(search, old):
    old_lines = len(old.split("\n"))
    search_lines = len(search.split("\n"))
    if search_lines >= max(old_lines + 3, old_lines * 2):
        return True
    if old_lines == 1:
        return False
    old_length = utf16_length(trim(old))
    return utf16_length(trim(search)) > max(old_length + 500, old_length * 4)


def levenshtein(a, b):
    if a == "" or b == "":
        return max(len(a), len(b))
    previous = list(range(len(b) + 1))
    for i, left in enumerate(a, 1):
        current = [i]
        for j, right in enumerate(b, 1):
            current.append(
                min(
                    previous[j] + 1,
                    current[j - 1] + 1,
                    previous[j - 1] + (left != right),
                )
            )
        previous = current
    return previous[-1]


def span(lines, start, end):
    """The text of `lines[start..=end]` joined by newlines."""
    return "\n".join(lines[start : end + 1])


def simple(content, find):
    yield find


def line_trimmed(content, find):
    lines = content.split("\n")
    search = find.split("\n")
    if search[-1] == "":
        search.pop()
    for i in range(len(lines) - len(search) + 1):
        if all(trim(lines[i + j]) == trim(line) for j, line in enumerate(search)):
            yield span(lines, i, i + len(search) - 1)


def similarity(lines, search, start, end, early_exit):
    block = end - start + 1
    checked = min(len(search) - 2, block - 2)
    if checked <= 0:
        return 1.0
    total = 0.0
    for j in range(1, min(len(search) - 1, block - 1)):
        original = trim(lines[start + j])
        wanted = trim(search[j])
        longest = max(len(original), len(wanted))
        if longest == 0:
            continue
        score = 1 - levenshtein(original, wanted) / longest
        total += score / checked if early_exit else score
        if early_exit and total >= 0.65:
            break
    return total if early_exit else total / checked


def block_anchor(content, find):
    lines = content.split("\n")
    search = find.split("\n")
    if len(search) < 3:
        return
    if search[-1] == "":
        search.pop()
    first = trim(search[0])
    last = trim(search[-1])
    max_delta = max(1, len(search) // 4)
    candidates = []
    for i, line in enumerate(lines):
        if trim(line) != first:
            continue
        for j in range(i + 2, len(lines)):
            if trim(lines[j]) == last:
                if abs((j - i + 1) - len(search)) <= max_delta:
                    candidates.append((i, j))
                break
    if not candidates:
        return
    if len(candidates) == 1:
        start, end = candidates[0]
        if similarity(lines, search, start, end, True) >= 0.65:
            yield span(lines, start, end)
        return
    best = None
    best_score = -1.0
    for start, end in candidates:
        score = similarity(lines, search, start, end, False)
        if score > best_score:
            best_score = score
            best = (start, end)
    if best_score >= 0.65 and best:
        yield span(lines, *best)


def collapse(text):
    return trim(re.sub(JS_SPACE + "+", " ", text))


def whitespace_normalized(content, find):
    wanted = collapse(find)
    lines = content.split("\n")
    for line in lines:
        if collapse(line) == wanted:
            yield line
        elif wanted in collapse(line):
            words = re.split(JS_SPACE + "+", trim(find))
            pattern = (JS_SPACE + "+").join(re.escape(word) for word in words)
            match = re.search(pattern, line)
            if match:
                yield match.group(0)
    find_lines = find.split("\n")
    if len(find_lines) > 1:
        for i in range(len(lines) - len(find_lines) + 1):
            block = "\n".join(lines[i : i + len(find_lines)])
            if collapse(block) == wanted:
                yield block


def without_indentation(text):
    lines = text.split("\n")
    indents = [
        len(line) - len(line.lstrip(JS_WHITESPACE)) for line in lines if trim(line)
    ]
    if not indents:
        return text
    least = min(indents)
    return "\n".join(line if not trim(line) else line[least:] for line in lines)


def indentation_flexible(content, find):
    wanted = without_indentation(find)
    lines = content.split("\n")
    size = len(find.split("\n"))
    for i in range(len(lines) - size + 1):
        block = "\n".join(lines[i : i + size])
        if without_indentation(block) == wanted:
            yield block


ESCAPES = {
    "n": "\n",
    "t": "\t",
    "r": "\r",
    "'": "'",
    '"': '"',
    "`": "`",
    "\\": "\\",
    "\n": "\n",
}


def unescape(text):
    return re.sub(
        r"\\(n|t|r|'|\"|`|\\|\n|\$)",
        lambda match: ESCAPES.get(match.group(1), "$"),
        text,
    )


def escape_normalized(content, find):
    wanted = unescape(find)
    if wanted in content:
        yield wanted
    lines = content.split("\n")
    size = len(wanted.split("\n"))
    for i in range(len(lines) - size + 1):
        block = "\n".join(lines[i : i + size])
        if unescape(block) == wanted:
            yield block


def multi_occurrence(content, find):
    start = 0
    while True:
        index = content.find(find, start)
        if index == -1:
            return
        yield find
        start = index + len(find)


def trimmed_boundary(content, find):
    wanted = trim(find)
    if wanted == find:
        return
    if wanted in content:
        yield wanted
    lines = content.split("\n")
    size = len(find.split("\n"))
    for i in range(len(lines) - size + 1):
        block = "\n".join(lines[i : i + size])
        if trim(block) == wanted:
            yield block


def context_aware(content, find):
    find_lines = find.split("\n")
    if len(find_lines) < 3:
        return
    if find_lines[-1] == "":
        find_lines.pop()
    lines = content.split("\n")
    first = trim(find_lines[0])
    last = trim(find_lines[-1])
    for i, line in enumerate(lines):
        if trim(line) != first:
            continue
        for j in range(i + 2, len(lines)):
            if trim(lines[j]) != last:
                continue
            block = lines[i : j + 1]
            if len(block) == len(find_lines):
                matching = total = 0
                for k in range(1, len(block) - 1):
                    left = trim(block[k])
                    right = trim(find_lines[k])
                    if left or right:
                        total += 1
                        matching += left == right
                if total == 0 or matching / total >= 0.5:
                    yield "\n".join(block)
                    break
            break


REPLACERS = (
    simple,
    line_trimmed,
    block_anchor,
    whitespace_normalized,
    indentation_flexible,
    escape_normalized,
    trimmed_boundary,
    context_aware,
    multi_occurrence,
)


# apply_patch


def strip_heredoc(text):
    match = re.match(r"^(?:cat\s+)?<<['\"]?(\w+)['\"]?\s*\n([\s\S]*?)\n\1\s*$", text)
    return match.group(2) if match else text


def parse_patch(text):
    lines = strip_heredoc(trim(text)).split("\n")
    stripped = [trim(line) for line in lines]
    begin = stripped.index("*** Begin Patch") if "*** Begin Patch" in stripped else -1
    end = stripped.index("*** End Patch") if "*** End Patch" in stripped else -1
    if begin == -1 or end == -1 or begin >= end:
        raise ValueError("Invalid patch format: missing Begin/End markers")
    hunks = []
    i = begin + 1
    while i < end:
        line = lines[i]
        header = parse_header(lines, i)
        if header is None:
            i += 1
            continue
        path, move_path, i = header
        if line.startswith("*** Add File:"):
            contents = []
            while i < len(lines) and not lines[i].startswith("***"):
                if lines[i].startswith("+"):
                    contents.append(lines[i][1:])
                i += 1
            hunks.append({"type": "add", "path": path, "contents": "\n".join(contents)})
        elif line.startswith("*** Delete File:"):
            hunks.append({"type": "delete", "path": path})
        else:
            chunks, i = parse_chunks(lines, i)
            hunks.append(
                {
                    "type": "update",
                    "path": path,
                    "move_path": move_path,
                    "chunks": chunks,
                }
            )
    return hunks


def parse_header(lines, i):
    line = lines[i]
    for marker in ("*** Add File:", "*** Delete File:"):
        if line.startswith(marker):
            path = trim(line[len(marker) :])
            return (path, None, i + 1) if path else None
    if line.startswith("*** Update File:"):
        path = trim(line[len("*** Update File:") :])
        move_path = None
        i += 1
        if i < len(lines) and lines[i].startswith("*** Move to:"):
            move_path = trim(lines[i][len("*** Move to:") :])
            i += 1
        return (path, move_path, i) if path else None
    return None


def parse_chunks(lines, i):
    chunks = []
    while i < len(lines) and not lines[i].startswith("***"):
        if not lines[i].startswith("@@"):
            i += 1
            continue
        context = trim(lines[i][2:])
        i += 1
        old, new = [], []
        end_of_file = False
        while i < len(lines) and not lines[i].startswith(("@@", "***")):
            line = lines[i]
            if line == "*** End of File":
                end_of_file = True
                i += 1
                break
            if line.startswith(" "):
                old.append(line[1:])
                new.append(line[1:])
            elif line.startswith("-"):
                old.append(line[1:])
            elif line.startswith("+"):
                new.append(line[1:])
            i += 1
        chunks.append(
            {"old": old, "new": new, "context": context or None, "eof": end_of_file}
        )
    return chunks, i


PUNCTUATION = {
    code: ascii
    for codes, ascii in (
        ([0x2018, 0x2019, 0x201A, 0x201B], "'"),
        ([0x201C, 0x201D, 0x201E, 0x201F], '"'),
        (range(0x2010, 0x2016), "-"),
        ([0x2026], "..."),
        ([0xA0], " "),
    )
    for code in codes
}


def normalize_unicode(text):
    return text.translate(PUNCTUATION)


def seek_sequence(lines, pattern, start, eof=False):
    if not pattern:
        return -1
    for same in (
        lambda a, b: a == b,
        lambda a, b: a.rstrip(JS_WHITESPACE) == b.rstrip(JS_WHITESPACE),
        lambda a, b: trim(a) == trim(b),
        lambda a, b: normalize_unicode(trim(a)) == normalize_unicode(trim(b)),
    ):
        candidates = []
        if eof and len(lines) - len(pattern) >= start:
            candidates.append(len(lines) - len(pattern))
        candidates += range(start, len(lines) - len(pattern) + 1)
        for i in candidates:
            if all(same(lines[i + j], line) for j, line in enumerate(pattern)):
                return i
    return -1


def derive_contents(path, chunks, text):
    """The updated file contents and whether they keep a BOM, as
    `deriveNewContentsFromChunks`."""
    bom, text = split_bom(text)
    lines = text.split("\n")
    if lines[-1] == "":
        lines.pop()
    replacements = []
    index = 0
    for chunk in chunks:
        if chunk["context"]:
            found = seek_sequence(lines, [chunk["context"]], index)
            if found == -1:
                raise ValueError(
                    f"Failed to find context '{chunk['context']}' in {path}"
                )
            index = found + 1
        if not chunk["old"]:
            at = len(lines) - 1 if lines and lines[-1] == "" else len(lines)
            replacements.append((at, 0, chunk["new"]))
            continue
        pattern = chunk["old"]
        new = chunk["new"]
        found = seek_sequence(lines, pattern, index, chunk["eof"])
        if found == -1 and pattern[-1] == "":
            pattern = pattern[:-1]
            if new and new[-1] == "":
                new = new[:-1]
            found = seek_sequence(lines, pattern, index, chunk["eof"])
        if found == -1:
            old = "\n".join(chunk["old"])
            raise ValueError(f"Failed to find expected lines in {path}:\n{old}")
        replacements.append((found, len(pattern), new))
        index = found + len(pattern)
    replacements.sort(key=lambda replacement: replacement[0])
    for start, length, segment in reversed(replacements):
        lines[start : start + length] = segment
    if not lines or lines[-1] != "":
        lines.append("")
    new_bom, contents = split_bom("\n".join(lines))
    return contents, bom or new_bom


def verification_failed(error):
    """JavaScript's `` `apply_patch verification failed: ${error}` `` for a thrown `Error`."""
    return ToolError(f"apply_patch verification failed: Error: {error}")


def remove(path):
    with file_system("remove", path):
        os.remove(path)


def apply_patch(request):
    directory = request["directory"]
    worktree = request["worktree"]
    patch_text = request["args"].get("patchText")
    if not patch_text:
        raise ToolError("patchText is required")
    try:
        hunks = parse_patch(patch_text)
    except ValueError as error:
        raise verification_failed(error) from None
    if not hunks:
        normalized = trim(patch_text.replace("\r\n", "\n").replace("\r", "\n"))
        if normalized == "*** Begin Patch\n*** End Patch":
            raise ToolError("patch rejected: empty patch")
        raise ToolError("apply_patch verification failed: no hunks found")

    changes = []
    for hunk in hunks:
        path = resolve(directory, hunk["path"])
        if hunk["type"] == "add":
            contents = hunk["contents"]
            if contents and not contents.endswith("\n"):
                contents += "\n"
            bom, contents = split_bom(contents)
            changes.append(
                {"type": "add", "path": path, "old": "", "new": contents, "bom": bom}
            )
        elif hunk["type"] == "update":
            if not os.path.isfile(path):
                raise ToolError(
                    f"apply_patch verification failed: Failed to read file to update: {path}"
                )
            bom, old = read_bom(path)
            try:
                new, bom = derive_contents(path, hunk["chunks"], join_bom(old, bom))
            except ValueError as error:
                raise verification_failed(error) from None
            move_path = (
                resolve(directory, hunk["move_path"]) if hunk["move_path"] else None
            )
            kind = "move" if move_path else "update"
            changes.append(
                {
                    "type": kind,
                    "path": path,
                    "move": move_path,
                    "old": old,
                    "new": new,
                    "bom": bom,
                }
            )
        else:
            try:
                bom, old = read_bom(path)
            except FileSystemFailure as failure:
                raise ToolError(f"apply_patch verification failed: {failure}") from None
            changes.append(
                {"type": "delete", "path": path, "old": old, "new": "", "bom": bom}
            )

    for change in changes:
        if change["type"] in ("add", "update"):
            write_with_dirs(change["path"], join_bom(change["new"], change["bom"]))
        elif change["type"] == "move":
            write_with_dirs(change["move"], join_bom(change["new"], change["bom"]))
            remove(change["path"])
        else:
            remove(change["path"])

    summary = []
    files = []
    diffs = []
    for change in changes:
        target = change.get("move") or change["path"]
        letter = {"add": "A", "delete": "D"}.get(change["type"], "M")
        summary.append(f"{letter} {relative(worktree, target)}")
        diff = unified_diff(change["path"], change["old"], change["new"])
        diffs.append(diff + "\n")
        additions, deletions = count_changes(change["old"], change["new"])
        if change["type"] == "delete":
            deletions = len(change["old"].split("\n"))
        file = {
            "filePath": change["path"],
            "relativePath": relative(worktree, target),
            "type": change["type"],
            "patch": diff,
            "additions": additions,
            "deletions": deletions,
        }
        if change.get("move"):
            file["movePath"] = change["move"]
        files.append(file)
    output = "Success. Updated the following files:\n" + "\n".join(summary)
    return {
        "output": output,
        "metadata": {"diff": "".join(diffs), "files": files, "diagnostics": {}},
    }


if __name__ == "__main__":
    main()
