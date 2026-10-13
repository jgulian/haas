#!/usr/bin/env python3
"""Build the docs site, with its examples and the Python SDK reference, the Rust API docs,
including private items, and the HTTP API reference, and optionally serve them locally."""

import argparse
import functools
import html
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
# The docs site, which owns the root of the output; the other docs are built into it.
SITE_CONFIG = ROOT / "mkdocs.yml"
# The HTTP API reference: a page that renders the pinned OpenAPI description beside it.
API_PAGE = ROOT / "scripts/api-docs.html"
OPENAPI = ROOT / "tests/fixtures/openapi.json"
# The page a diagram in the Rust docs opens on, the index of every diagram, and their styles.
DIAGRAM_PAGE = ROOT / "scripts/diagram-page.html"
DIAGRAM_INDEX = ROOT / "scripts/diagram-index.html"
DIAGRAM_STYLE = ROOT / "scripts/diagram.css"
# What the Rust docs and diagram.html share when they draw a diagram.
DIAGRAM_SCRIPT = ROOT / "scripts/diagram.js"
# The profiles scripts/profile_turn.py last wrote, whose means fill the diagrams' timing
# templates. They're measurements of one machine, so only a local build has them.
PROFILES = ROOT / "target/profiles"
# A diagram in a built page, with the paragraph that introduces it when there is one.
DIAGRAM = re.compile(
    r'(?:<p>((?:(?!<p>).)*?)</p>\s*)?<div class="example-wrap"><pre class="language-mermaid">'
    r"<code>(.*?)</code></pre>",
    re.DOTALL,
)
# What each kind of diagram shows, by its first word.
DIAGRAM_KINDS = {
    "sequenceDiagram": "Sequence",
    "flowchart": "Module graph",
    "erDiagram": "Schema",
}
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
    # Rustdoc never deletes pages for removed crates or modules. MkDocs empties the output
    # directory itself, so it runs before the others write into it.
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
    (DOCS / "api").mkdir()
    shutil.copy(API_PAGE, DOCS / "api/index.html")
    shutil.copy(OPENAPI, DOCS / "api/openapi.json")
    shutil.copy(DIAGRAM_PAGE, DOCS / "diagram.html")
    shutil.copy(DIAGRAM_STYLE, DOCS / "diagram.css")
    shutil.copy(DIAGRAM_SCRIPT, DOCS / "diagram.js")
    (DOCS / "diagrams.html").write_text(
        DIAGRAM_INDEX.read_text().replace("<!-- diagrams -->", diagram_index())
    )
    (DOCS / "profiles").mkdir()
    for profile in PROFILES.glob("*.json"):
        shutil.copy(profile, DOCS / "profiles")


def diagram_index() -> str:
    """The index's list: every diagram in the built Rust docs, under the page it's on, linked to
    its anchor there. A diagram on two pages, as an item's re-export repeats its docs, is listed
    on the one with the shorter path."""
    sections: dict[tuple[str, str], list[str]] = {}
    seen = set()
    pages = sorted(
        DOCS.glob("haas/**/*.html"), key=lambda page: (len(page.parts), page)
    )
    for page in pages:
        text = page.read_text()
        title = re.search(r"<title>(.*?) - Rust</title>", text)
        for number, (introduction, code) in enumerate(DIAGRAM.findall(text), 1):
            source = html.unescape(code)
            if source in seen:
                continue
            seen.add(source)
            plain = html.unescape(re.sub(r"<[^>]+>", "", introduction)).strip()
            summary = plain.split(". ")[0].rstrip(".:") if plain else "Diagram"
            kind = DIAGRAM_KINDS.get(source.split(maxsplit=1)[0], "Diagram")
            link = f"{page.relative_to(DOCS)}#diagram-{number}"
            name = title.group(1) if title else page.stem
            sections.setdefault((name, str(page.relative_to(DOCS))), []).append(
                f'<li><a href="{link}">{html.escape(summary)}</a> '
                f'<span class="kind">· {kind}</span></li>'
            )
    return "\n".join(
        f'<h2><a href="{page}">{html.escape(name)}</a></h2>\n<ul>\n'
        + "\n".join(items)
        + "\n</ul>"
        for (name, page), items in sections.items()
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
