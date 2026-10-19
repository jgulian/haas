import asyncio
from pathlib import Path

from sim.diagram import Diagram
from sim.vms import vm_crash

ROOT = Path(__file__).resolve().parents[2]
CLAIM = ROOT / "src/workspace/claim/diagrams"
CAPABILITIES = ROOT / "src/workspace/capabilities/diagrams"
NETWORK = ROOT / "src/workspace/capabilities/network/diagrams"


def test_a_vm_is_restored_from_a_save_after_a_crash(tmp_path: Path):
    recorded = asyncio.run(vm_crash("codex").run(tmp_path))
    for name in ["create_vm", "save_running_vm", "restore_from_save"]:
        Diagram.in_file(CLAIM / f"{name}.mmd").check(recorded)
    for name in ["launch", "resume", "prepare_snapshot"]:
        Diagram.in_file(CAPABILITIES / f"{name}.mmd").check(recorded)
    for name in ["launch", "resume", "prepare_snapshot"]:
        Diagram.in_file(NETWORK / f"{name}.mmd").check(recorded)
