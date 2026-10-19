#!/usr/bin/env python3
"""Build the Rust API docs, including private items, at the root, and the Python SDK reference
at /python-sdk/, and optionally serve them locally."""

import argparse
import functools
import http.server
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

from check import PYTHON

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "target/doc"
HEADER = ROOT / "scripts/rustdoc-header.html"
# The Python SDK reference, built into its own directory of the output.
SITE_CONFIG = ROOT / "mkdocs.yml"
# The root page. Rustdoc puts the crate's pages under haas/, and its own index page is unstable.
INDEX = (
    '<!doctype html>\n<meta http-equiv="refresh" content="0; url=haas/index.html">\n'
)
# The page a diagram in the Rust docs opens on, and its styles.
DIAGRAM_PAGE = ROOT / "scripts/diagram-page.html"
DIAGRAM_STYLE = ROOT / "scripts/diagram.css"
# The profiles scripts/profile.py last wrote, whose means fill the diagrams' timing
# templates. They're measurements of one machine, so only a local build has them.
PROFILES = ROOT / "target/profiles"
# A `# Properties` entry names its test as `path/to/file.rs::test_name`.
TEST_REFERENCE = re.compile(r"`((?:src|tests)/[\w/]+\.rs)::(\w+)`")
# A doc comment links a Mermaid diagram as `diagram:<path>`, its file's path in the repository,
# which scripts/rustdoc-header.html points at diagram.html.
DIAGRAM_LINK = re.compile(r"\]\(diagram:([\w/.]+\.mmd)\)")
# Where the diagrams are published, each at its path in the repository.
DIAGRAMS = DOCS / "diagrams"


def check_test_references():
    missing = []
    for source in sorted((ROOT / "src").rglob("*.rs")):
        for line in source.read_text().splitlines():
            if not line.lstrip().startswith(("//!", "///")):
                continue
            for path, test in TEST_REFERENCE.findall(line):
                target = ROOT / path
                if not target.is_file() or f"fn {test}(" not in target.read_text():
                    missing.append(f"{source.relative_to(ROOT)}: {path}::{test}")
    if missing:
        raise SystemExit("Docs name missing tests:\n" + "\n".join(missing))


def diagram_links() -> set[str]:
    """The diagram files the doc comments link to. Fails when a link names a missing file or
    a diagram under src/ has no link."""
    linked = {
        path
        for source in sorted((ROOT / "src").rglob("*.rs"))
        for line in source.read_text().splitlines()
        if line.lstrip().startswith(("//!", "///"))
        for path in DIAGRAM_LINK.findall(line)
    }
    missing = sorted(path for path in linked if not (ROOT / path).is_file())
    unlinked = sorted(
        str(path.relative_to(ROOT))
        for path in (ROOT / "src").rglob("*.mmd")
        if str(path.relative_to(ROOT)) not in linked
    )
    if missing or unlinked:
        raise SystemExit(
            "Docs link missing diagrams:\n"
            + "\n".join(missing)
            + "\nDiagrams without a doc link:\n"
            + "\n".join(unlinked)
        )
    return linked


def build():
    check_test_references()
    subprocess.run([sys.executable, ROOT / "scripts/diagrams.py"], check=True)
    diagrams = diagram_links()
    # Rustdoc never deletes pages for removed crates or modules.
    shutil.rmtree(DOCS, ignore_errors=True)
    subprocess.run(
        [*PYTHON, "mkdocs", "build", "--strict", "--config-file", SITE_CONFIG],
        cwd=ROOT,
        check=True,
    )
    subprocess.run(
        ["cargo", "doc", "--locked", "--no-deps", "--lib", "--document-private-items"],
        cwd=ROOT,
        check=True,
        # These docs always include private items, so public overviews may link to them.
        env={
            **os.environ,
            "RUSTDOCFLAGS": "-D warnings -A rustdoc::private-intra-doc-links "
            f"--html-in-header {HEADER}",
        },
    )
    (DOCS / "index.html").write_text(INDEX)
    shutil.copy(DIAGRAM_PAGE, DOCS / "diagram.html")
    shutil.copy(DIAGRAM_STYLE, DOCS / "diagram.css")
    for path in diagrams:
        (DIAGRAMS / path).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(ROOT / path, DIAGRAMS / path)
    (DOCS / "profiles").mkdir()
    for profile in PROFILES.glob("*.json"):
        shutil.copy(profile, DOCS / "profiles")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["build", "serve"])
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument(
        "--host",
        default="127.0.0.1",
        help="Address to bind; use 0.0.0.0 when a forwarded port cannot reach localhost",
    )
    args = parser.parse_args()

    build()
    if args.command == "serve":
        handler = functools.partial(
            http.server.SimpleHTTPRequestHandler, directory=DOCS
        )
        with http.server.ThreadingHTTPServer((args.host, args.port), handler) as server:
            url = f"http://{args.host}:{args.port}"
            print(f"Serving {url}/", flush=True)
            server.serve_forever()


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as error:
        raise SystemExit(error.returncode) from None
    except KeyboardInterrupt:
        pass
