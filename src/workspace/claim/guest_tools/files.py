"""Copies workspace files to and from the host: one file out, one file in, or a snapshot.

Invoked as `python3 -c <this script> <op> <directory> <argument>`, with paths relative to
`directory`:
- `read <directory> <path>` prints the file's bytes.
- `write <directory> <path>` replaces the file with stdin's bytes.
- `snapshot <directory> <{"include", "exclude"} as JSON>` prints a gzip tarball.
A read or write the workspace's files refuse exits with `REFUSED` and prints the refusal's kind
as a JSON string on stderr; any other failure exits otherwise. Every operation is safe to repeat.
Standard library only, Python 3.9 or newer.
"""

import errno
import json
import os
import re
import stat
import sys
import tarfile
import tempfile

CHUNK = 65536

REFUSED = 3

# How each refusal shows up; `FileError` in `tools/workspace.rs` names the same kinds.
REFUSALS = {
    errno.ENOENT: "missing",
    errno.ENOTDIR: "not_directory",
    errno.EISDIR: "is_directory",
    errno.EACCES: "permission_denied",
    errno.EPERM: "not_permitted",
    errno.ENOSPC: "no_space",
    errno.EDQUOT: "no_space",
    errno.EFBIG: "no_space",
    errno.EROFS: "read_only",
    errno.ENAMETOOLONG: "name_too_long",
    errno.ELOOP: "symlink_loop",
    # Opening a socket.
    errno.ENXIO: "not_regular_file",
}


class Refused(Exception):
    def __init__(self, kind):
        super().__init__(kind)
        self.kind = kind


def main():
    kind, directory, argument = sys.argv[1:4]
    os.chdir(directory)
    if kind == "snapshot":
        options = json.loads(argument)
        snapshot(options["include"], options["exclude"])
        return
    try:
        if kind == "read":
            read(argument)
        else:
            write(argument)
    except Refused as refusal:
        refuse(refusal.kind)
    except OSError as error:
        if error.errno not in REFUSALS:
            raise
        refuse(REFUSALS[error.errno])


def refuse(kind):
    json.dump(kind, sys.stderr)
    sys.exit(REFUSED)


def read(path):
    """Prints a regular file. It finds the path first, then opens the file, so a refusal tells
    which step failed. Anything but a regular file is refused before it's read, so a FIFO or a
    device can't block or stream forever."""
    try:
        refuse_unless_regular(os.stat(path).st_mode)
    # Only finding the path searches the directories on the way to it.
    except PermissionError as error:
        if error.errno != errno.EACCES:
            raise
        raise Refused("search_denied") from None
    # Opening without blocking can't wait on a FIFO that replaced the file since.
    descriptor = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
    refuse_unless_regular(os.fstat(descriptor).st_mode)
    os.set_blocking(descriptor, True)
    with os.fdopen(descriptor, "rb") as file:
        while data := file.read(CHUNK):
            sys.stdout.buffer.write(data)


def refuse_unless_regular(mode):
    if stat.S_ISDIR(mode):
        raise Refused("is_directory")
    if not stat.S_ISREG(mode):
        raise Refused("not_regular_file")


def write(path):
    """Replaces the file at `path` with stdin, creating its directories. The bytes go to a
    temporary file beside it that is renamed over it, so a failed write leaves the old file
    whole. A symbolic link is written through, and an existing file keeps its permissions."""
    target = os.path.realpath(path)
    parent = os.path.dirname(target)
    try:
        os.makedirs(parent, exist_ok=True)
    # A component of the parent is a file.
    except FileExistsError:
        raise Refused("not_directory") from None
    if os.path.isdir(target):
        raise Refused("is_directory")
    try:
        mode = stat.S_IMODE(os.stat(target).st_mode)
    except FileNotFoundError:
        umask = os.umask(0)
        os.umask(umask)
        mode = 0o666 & ~umask
    descriptor, staged = tempfile.mkstemp(
        dir=parent, prefix=f".{os.path.basename(target)}."
    )
    try:
        with os.fdopen(descriptor, "wb") as file:
            while data := sys.stdin.buffer.read(CHUNK):
                file.write(data)
            os.fchmod(file.fileno(), mode)
        os.replace(staged, target)
    except BaseException:
        os.unlink(staged)
        raise


def snapshot(include, exclude):
    """Prints a gzip tarball of the files `files` selects, named relative to the directory."""
    with tarfile.open(fileobj=sys.stdout.buffer, mode="w|gz") as archive:
        for path in files(include, exclude):
            archive.add(path, recursive=False)


def files(include, exclude):
    """Returns the paths, relative to the directory and sorted, of its files and symbolic links
    that an `include` glob selects, or every one without any, and no `exclude` glob does.

    Globs follow `.gitignore`: `*` and `?` stay within one path segment, `**` crosses them, a
    glob with a slash before its end is anchored at the directory, and a trailing slash matches
    only directories. A glob that matches a directory covers everything inside it.
    """
    included = [glob_pattern(glob) for glob in include]
    excluded = [glob_pattern(glob) for glob in exclude]
    found = []
    for root, directories, names in os.walk("."):
        relative = os.path.relpath(root, ".")
        prefix = "" if relative == "." else relative.replace(os.sep, "/") + "/"
        directories[:] = [
            name
            for name in directories
            if not os.path.islink(os.path.join(root, name))
            and not matches(excluded, prefix + name, True)
        ]
        names += [
            name
            for name in os.listdir(root)
            if os.path.islink(os.path.join(root, name))
        ]
        for name in names:
            path = prefix + name
            if matches(excluded, path, False):
                continue
            if included and not covered(included, path):
                continue
            found.append(path)
    return sorted(set(found))


def glob_pattern(glob):
    """Compiles one `.gitignore`-style glob into (regex, directories only)."""
    directories_only = glob.endswith("/")
    glob = glob.rstrip("/")
    anchored = "/" in glob
    glob = glob.lstrip("/")
    regex = ""
    index = 0
    while index < len(glob):
        if glob.startswith("**/", index):
            regex += "(?:.*/)?"
            index += 3
        elif glob.startswith("**", index):
            regex += ".*"
            index += 2
        elif glob[index] == "*":
            regex += "[^/]*"
            index += 1
        elif glob[index] == "?":
            regex += "[^/]"
            index += 1
        else:
            regex += re.escape(glob[index])
            index += 1
    prefix = "" if anchored else "(?:.*/)?"
    return re.compile(prefix + regex), directories_only


def matches(patterns, path, is_directory):
    return any(
        regex.fullmatch(path) and (is_directory or not directories_only)
        for regex, directories_only in patterns
    )


def covered(patterns, path):
    """Whether a pattern matches `path` or one of the directories above it."""
    parts = path.split("/")
    ancestors = ["/".join(parts[:end]) for end in range(1, len(parts))]
    return matches(patterns, path, False) or any(
        matches(patterns, ancestor, True) for ancestor in ancestors
    )


main()
