#!/usr/bin/env python3
"""Wraps a Markdown file in a standalone HTML page with CDN Markdown and Mermaid renderers.

Usage:
  scripts/render_markdown.py INPUT.md [OUTPUT.html]
"""

import html
import json
import sys
from pathlib import Path

TEMPLATE = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{title}</title>
  <style>
    :root {{
      --bg: #f7f8fa;
      --fg: #1b1f27;
      --muted: #5b6372;
      --rule: #d9dde5;
      --frame: #ffffff;
      --code-bg: #eef1f6;
    }}
    @media (prefers-color-scheme: dark) {{
      :root {{
        --bg: #12151b;
        --fg: #e4e7ee;
        --muted: #9aa3b2;
        --rule: #2a303b;
        --frame: #181c24;
        --code-bg: #1f2530;
        color-scheme: dark;
      }}
    }}
    body {{
      margin: 0;
      background: var(--bg);
      color: var(--fg);
      font-family: system-ui, -apple-system, sans-serif;
      line-height: 1.6;
    }}
    main {{
      max-width: 960px;
      margin: 0 auto;
      padding: 32px 24px 64px;
    }}
    h1, h2, h3 {{
      line-height: 1.3;
      margin-top: 1.6em;
    }}
    h1:first-child {{
      margin-top: 0;
    }}
    code {{
      font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
      font-size: 0.9em;
      background: var(--code-bg);
      padding: 0.15em 0.35em;
      border-radius: 4px;
    }}
    pre code {{
      display: block;
      padding: 14px 16px;
      overflow-x: auto;
    }}
    table {{
      width: 100%;
      border-collapse: collapse;
      margin: 16px 0;
      background: var(--frame);
    }}
    th, td {{
      border: 1px solid var(--rule);
      padding: 8px 12px;
      text-align: left;
    }}
    .mermaid {{
      background: var(--frame);
      border: 1px solid var(--rule);
      border-radius: 8px;
      padding: 20px;
      margin: 16px 0;
      overflow-x: auto;
      display: flex;
      justify-content: center;
    }}
  </style>
</head>
<body>
  <main id="content"></main>
  <script src="https://cdn.jsdelivr.net/npm/marked/marked.min.js"></script>
  <script type="module">
    import mermaid from "https://cdn.jsdelivr.net/npm/mermaid@11/dist/mermaid.esm.min.mjs";

    const markdown = {markdown};
    const content = document.getElementById("content");
    content.innerHTML = marked.parse(markdown);

    for (const code of content.querySelectorAll("pre > code.language-mermaid")) {{
      const diagram = document.createElement("div");
      diagram.className = "mermaid";
      diagram.textContent = code.textContent;
      code.parentElement.replaceWith(diagram);
    }}

    const dark = window.matchMedia("(prefers-color-scheme: dark)").matches;
    mermaid.initialize({{
      startOnLoad: false,
      theme: dark ? "dark" : "default",
    }});
    await mermaid.run();
  </script>
</body>
</html>
"""


def main() -> None:
    if len(sys.argv) not in (2, 3):
        print(__doc__.strip(), file=sys.stderr)
        sys.exit(2)

    input_path = Path(sys.argv[1])
    markdown = input_path.read_text(encoding="utf-8")
    rendered = TEMPLATE.format(
        title=html.escape(input_path.name),
        markdown=json.dumps(markdown).replace("</", "<\\/"),
    )

    if len(sys.argv) == 3:
        Path(sys.argv[2]).write_text(rendered, encoding="utf-8")
    else:
        sys.stdout.write(rendered)


if __name__ == "__main__":
    main()
