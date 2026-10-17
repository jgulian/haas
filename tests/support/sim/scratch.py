"""Where the checks, the tests and the profiling scripts put temporary files: `target/tmp` under
this checkout. Not the system default, which may be a small RAM-backed tmpfs that VM snapshots
fill, and which concurrent runs from other checkouts would share. Start at `use`."""

import os
import tempfile
from pathlib import Path

TMPDIR = Path(__file__).resolve().parents[3] / "target/tmp"


def use() -> None:
    """Makes TMPDIR the temporary directory of this process and every process it starts. The
    environment can't override it."""
    TMPDIR.mkdir(parents=True, exist_ok=True)
    os.environ["TMPDIR"] = str(TMPDIR)
    tempfile.tempdir = str(TMPDIR)
