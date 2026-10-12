import asyncio
import subprocess
import tarfile

import pytest
from haas import Git, Haas, HaasError


def create(server, source):
    async def scenario():
        async with Haas(server.url, poll_interval=0.05) as haas:
            await haas.create_workspace(source)

    asyncio.run(scenario())


def uploaded(server):
    """The files of the one archive the server stored, and the archive."""
    [archive] = (server.store / "archives").iterdir()
    with tarfile.open(archive) as tarball:
        names = sorted(m.name for m in tarball.getmembers() if m.isfile())
    return names, archive


def git(directory, *arguments):
    subprocess.run(
        ["git", "-C", str(directory), *arguments], check=True, capture_output=True
    )


def test_a_directory_is_uploaded_whole(server, tmp_path):
    (tmp_path / "repo" / "sub").mkdir(parents=True)
    (tmp_path / "repo" / "a.txt").write_text("a")
    (tmp_path / "repo" / "sub" / "b.txt").write_text("b")
    create(server, tmp_path / "repo")

    names, _ = uploaded(server)
    assert names == ["a.txt", "sub/b.txt"]


def test_a_tarball_is_uploaded_as_it_is(server, tmp_path):
    (tmp_path / "a.txt").write_text("a")
    archive = tmp_path / "source.tar.gz"
    with tarfile.open(archive, "w:gz") as tarball:
        tarball.add(tmp_path / "a.txt", arcname="a.txt")
    create(server, archive)

    _, stored = uploaded(server)
    assert stored.read_bytes() == archive.read_bytes()


def repository(path):
    """A repository whose `main` holds a.txt and whose `feature` adds b.txt, on `main`."""
    path.mkdir()
    git(path, "init", "--quiet", "--initial-branch=main")
    git(path, "config", "user.email", "test@example.com")
    git(path, "config", "user.name", "Test")
    (path / "a.txt").write_text("a")
    git(path, "add", ".")
    git(path, "commit", "--quiet", "-m", "a")
    git(path, "checkout", "--quiet", "-b", "feature")
    (path / "b.txt").write_text("b")
    git(path, "add", ".")
    git(path, "commit", "--quiet", "-m", "b")
    git(path, "checkout", "--quiet", "main")
    return path


def test_a_git_repository_is_cloned_at_its_ref_with_its_history(server, tmp_path):
    origin = repository(tmp_path / "origin")
    create(server, Git(origin.as_uri(), ref="feature"))

    names, _ = uploaded(server)
    assert {"a.txt", "b.txt", ".git/HEAD"} <= set(names)


def test_a_local_repository_sends_its_history_and_only_what_its_head_committed(
    server, tmp_path
):
    origin = repository(tmp_path / "origin")
    (origin / ".gitignore").write_text("*.log\n")
    (origin / "a.txt").write_text("edited")
    (origin / "untracked.txt").write_text("u")
    (origin / "debug.log").write_text("l")
    create(server, Git(origin))

    names, archive = uploaded(server)
    files = [name for name in names if not name.startswith(".git/")]
    assert files == ["a.txt"]
    unpacked = tmp_path / "unpacked"
    with tarfile.open(archive) as tarball:
        tarball.extractall(unpacked, filter="data")
    assert (unpacked / "a.txt").read_text() == "a"
    history = subprocess.run(
        ["git", "-C", str(unpacked), "rev-list", "--all", "--count"],
        check=True,
        capture_output=True,
        text=True,
    )
    assert history.stdout.strip() == "2"
    status = subprocess.run(
        ["git", "-C", str(unpacked), "status", "--porcelain"],
        check=True,
        capture_output=True,
        text=True,
    )
    assert status.stdout == ""


def test_without_git_only_the_checked_out_files_are_sent(server, tmp_path):
    origin = repository(tmp_path / "origin")
    create(server, Git(origin, ref="feature", include_git=False))

    names, _ = uploaded(server)
    assert names == ["a.txt", "b.txt"]


def test_a_failed_clone_raises_and_creates_nothing(server, tmp_path):
    with pytest.raises(HaasError, match="git clone failed"):
        create(server, Git((tmp_path / "missing").as_uri()))
    assert not (server.store / "archives").exists()
