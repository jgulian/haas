#!/usr/bin/env python3
"""Build the Rust API docs, including private items, the HTTP API reference and the Python SDK
reference, and optionally serve them locally."""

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
# Builds the Python SDK reference into `target/doc/python`, beside the Rust docs so one server
# serves both.
SDK_CONFIG = ROOT / "sdk/python/mkdocs.yml"
# The HTTP API reference: a page that renders the pinned OpenAPI description beside it.
API_PAGE = ROOT / "scripts/api-docs.html"
OPENAPI = ROOT / "tests/fixtures/openapi.json"
# A `# Properties` entry names its test as `path/to/file.rs::test_name`.
TEST_REFERENCE = re.compile(r"`((?:src|tests)/[\w/]+\.rs)::(\w+)`")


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


def build():
    check_test_references()
    subprocess.run([sys.executable, ROOT / "scripts/diagrams.py"], check=True)
    # Rustdoc never deletes pages for removed crates or modules.
    shutil.rmtree(DOCS, ignore_errors=True)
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
    subprocess.run(
        [*PYTHON, "mkdocs", "build", "--strict", "--config-file", SDK_CONFIG],
        cwd=ROOT,
        check=True,
    )
    (DOCS / "api").mkdir()
    shutil.copy(API_PAGE, DOCS / "api/index.html")
    shutil.copy(OPENAPI, DOCS / "api/openapi.json")
    # Rustdoc writes no page at the root, so send it to the crate docs.
    (DOCS / "index.html").write_text(
        '<meta http-equiv="refresh" content="0; url=haas/">'
    )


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
