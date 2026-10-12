"""Generate the docs site's Examples page from the scripts in docs/examples, when MkDocs builds it
through the gen-files plugin. Each script's docstring becomes its section: the first line the
heading and the rest the description above the script's code. The quickstart comes first.
"""

import ast
from pathlib import Path

import mkdocs_gen_files

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "docs/examples"
FIRST = "quickstart.py"


def section(script: Path) -> str:
    source = script.read_text()
    module = ast.parse(source)
    docstring = ast.get_docstring(module)
    assert docstring is not None, f"{script.name} needs a docstring"
    heading, _, description = docstring.partition("\n")
    # The docstring is the prose above the code, so the code starts after it.
    code = "".join(source.splitlines(True)[module.body[0].end_lineno :]).lstrip("\n")
    return (
        f"## {heading.removesuffix('.')}\n\n{description.strip()}\n\n"
        f'```python title="{script.name}"\n{code}```\n'
    )


scripts = sorted(
    EXAMPLES.glob("*.py"), key=lambda script: (script.name != FIRST, script.name)
)
with mkdocs_gen_files.open("examples.md", "w") as page:
    page.write("# Examples\n\nRunnable scripts using the Python SDK.\n\n")
    page.write("\n".join(section(script) for script in scripts))
