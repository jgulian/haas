"""Answers one of Codex's exec-server file operations in the workspace, as Codex's own local file
system answers it: `python3 -c <this> <method> <params>`, where `params` is the request's JSON,
and a file to write arrives base64 on stdin. Prints {"result": ...}, or
{"error": {"code", "message"}} with the code Codex turns into an I/O error's kind.

With `followSymlinks` false, no component of the path may be a symbolic link: each directory is
opened from `/` without following one, and a link at the end is refused. Reading and writing a
file reach here only then; otherwise they go through the workspace's own file tools.
"""

import base64
import json
import os
import shutil
import stat
import sys
from urllib.parse import quote, unquote, urlparse

NOT_FOUND = -32004
INVALID_REQUEST = -32600
INTERNAL_ERROR = -32603

# How a directory on the way to a path is opened without following a link, as Codex opens it.
DIRECTORY_FLAGS = os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC


def path(uri: str) -> str:
    parsed = urlparse(uri)
    if parsed.scheme != "file":
        raise ValueError(f"{uri} is not a file URI")
    return unquote(parsed.path)


def follows(params: dict) -> bool:
    return params.get("followSymlinks", True) is not False


def components(target: str) -> list[str]:
    """The names on the way to `target`, which must be absolute and normalized."""
    names = [name for name in target.split("/") if name]
    if not target.startswith("/") or any(name in (".", "..") for name in names):
        raise ValueError("no-follow filesystem operations require a normalized path")
    return names


def open_parent(target: str) -> tuple[int, str]:
    """The directory holding `target`, opened without following links, and its name in it."""
    *directories, leaf = components(target) or [""]
    if not leaf:
        raise ValueError("path must name an entry")
    directory = os.open("/", DIRECTORY_FLAGS)
    for name in directories:
        try:
            child = os.open(name, DIRECTORY_FLAGS, dir_fd=directory)
        finally:
            os.close(directory)
        directory = child
    return directory, leaf


def refuse_link(mode: int) -> None:
    if stat.S_ISLNK(mode):
        raise ValueError("path contains a symbolic link")


def metadata(status: os.stat_result, is_symlink: bool) -> dict:
    return {
        "isDirectory": stat.S_ISDIR(status.st_mode),
        "isFile": stat.S_ISREG(status.st_mode),
        "isSymlink": is_symlink,
        "size": status.st_size,
        # Linux's stat has no creation time, which Codex reports as 0 too.
        "createdAtMs": 0,
        "modifiedAtMs": status.st_mtime_ns // 1_000_000,
    }


def get_metadata(params: dict) -> dict:
    target = path(params["path"])
    if follows(params):
        link = os.lstat(target)
        is_symlink = stat.S_ISLNK(link.st_mode)
        return metadata(os.stat(target) if is_symlink else link, is_symlink)
    if not components(target):
        return metadata(os.stat("/"), False)
    directory, leaf = open_parent(target)
    try:
        status = os.stat(leaf, dir_fd=directory, follow_symlinks=False)
    finally:
        os.close(directory)
    refuse_link(status.st_mode)
    return metadata(status, False)


def read_directory(params: dict) -> dict:
    entries = []
    with os.scandir(path(params["path"])) as scan:
        for entry in scan:
            try:
                status = entry.stat()
            except OSError:
                # A broken symbolic link.
                continue
            entries.append(
                {
                    "fileName": entry.name,
                    "isDirectory": stat.S_ISDIR(status.st_mode),
                    "isFile": stat.S_ISREG(status.st_mode),
                }
            )
    return {"entries": entries}


def create_directory(params: dict) -> dict:
    target = path(params["path"])
    recursive = params.get("recursive", True) is not False
    if follows(params):
        if recursive:
            os.makedirs(target, exist_ok=True)
        else:
            os.mkdir(target)
        return {}
    names = components(target)
    if not names and not recursive:
        raise FileExistsError("directory already exists")
    directory = os.open("/", DIRECTORY_FLAGS)
    try:
        for index, name in enumerate(names):
            if not recursive and index == len(names) - 1:
                os.mkdir(name, dir_fd=directory)
                break
            try:
                child = os.open(name, DIRECTORY_FLAGS, dir_fd=directory)
            except FileNotFoundError:
                if not recursive:
                    raise
                try:
                    os.mkdir(name, dir_fd=directory)
                except FileExistsError:
                    pass
                child = os.open(name, DIRECTORY_FLAGS, dir_fd=directory)
            os.close(directory)
            directory = child
    finally:
        os.close(directory)
    return {}


def remove(params: dict) -> dict:
    target = path(params["path"])
    recursive = params.get("recursive", True) is not False
    force = params.get("force", True) is not False
    if follows(params):
        try:
            link = os.lstat(target)
        except FileNotFoundError:
            if force:
                return {}
            raise
        if not stat.S_ISDIR(link.st_mode):
            os.unlink(target)
        elif recursive:
            shutil.rmtree(target)
        else:
            os.rmdir(target)
        return {}
    if recursive:
        raise OSError(f"recursive no-follow removal is unsupported: {target}")
    try:
        directory, leaf = open_parent(target)
    except FileNotFoundError:
        if force:
            return {}
        raise
    try:
        try:
            status = os.stat(leaf, dir_fd=directory, follow_symlinks=False)
        except FileNotFoundError:
            if force:
                return {}
            raise
        refuse_link(status.st_mode)
        if stat.S_ISDIR(status.st_mode):
            os.rmdir(leaf, dir_fd=directory)
        else:
            os.unlink(leaf, dir_fd=directory)
    finally:
        os.close(directory)
    return {}


def copy(params: dict) -> dict:
    source = path(params["sourcePath"])
    destination = path(params["destinationPath"])
    link = os.lstat(source)
    if stat.S_ISDIR(link.st_mode):
        if not params["recursive"]:
            raise ValueError(
                "fs/copy requires recursive: true when sourcePath is a directory"
            )
        shutil.copytree(source, destination, symlinks=True)
    elif stat.S_ISLNK(link.st_mode):
        os.symlink(os.readlink(source), destination)
    else:
        shutil.copy(source, destination)
    return {}


def canonicalize(params: dict) -> dict:
    return {
        "path": "file://" + quote(os.path.realpath(path(params["path"]), strict=True))
    }


def open_regular_file(params: dict, flags: int) -> int:
    """The regular file at the request's path, opened without following any link. Opening it
    without blocking keeps a FIFO or device from hanging before it is refused."""
    directory, leaf = open_parent(path(params["path"]))
    try:
        file = os.open(
            leaf,
            flags | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC,
            0o666,
            dir_fd=directory,
        )
    finally:
        os.close(directory)
    if not stat.S_ISREG(os.fstat(file).st_mode):
        os.close(file)
        raise ValueError("path is not a regular file")
    return file


def read_file(params: dict) -> dict:
    file = open_regular_file(params, os.O_RDONLY)
    with os.fdopen(file, "rb") as contents:
        return {"dataBase64": base64.b64encode(contents.read()).decode()}


def write_file(params: dict) -> dict:
    file = open_regular_file(params, os.O_WRONLY | os.O_CREAT)
    with os.fdopen(file, "wb") as contents:
        contents.truncate(0)
        contents.write(base64.b64decode(sys.stdin.read()))
    return {}


METHODS = {
    "fs/getMetadata": get_metadata,
    "fs/readDirectory": read_directory,
    "fs/createDirectory": create_directory,
    "fs/remove": remove,
    "fs/copy": copy,
    "fs/canonicalize": canonicalize,
    "fs/readFile": read_file,
    "fs/writeFile": write_file,
}


def main() -> None:
    method, params = sys.argv[1], json.loads(sys.argv[2])
    try:
        answer = {"result": METHODS[method](params)}
    except FileNotFoundError as error:
        answer = {"error": {"code": NOT_FOUND, "message": str(error)}}
    except (PermissionError, ValueError) as error:
        answer = {"error": {"code": INVALID_REQUEST, "message": str(error)}}
    except OSError as error:
        answer = {"error": {"code": INTERNAL_ERROR, "message": str(error)}}
    print(json.dumps(answer))


main()
