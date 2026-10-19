import asyncio
from pathlib import Path

from sim.diagram import Diagram
from sim.vms import vm_crash

ROOT = Path(__file__).resolve().parents[2]
CLAIM = ROOT / "src/workspace/claim.rs"
CAPABILITIES = ROOT / "src/workspace/capabilities/mod.rs"
NETWORK = ROOT / "src/workspace/capabilities/network/mod.rs"


def test_a_vm_is_restored_from_a_save_after_a_crash(tmp_path: Path):
    recorded = asyncio.run(vm_crash("codex").run(tmp_path))
    for title in [
        "Creating a VM for a new workspace",
        "Saving a running VM",
        "Restoring a VM from a save taken while it ran",
    ]:
        Diagram.in_docs(CLAIM, title).check(recorded)
    for title in [
        "Launching a VM's capabilities",
        "Resuming a VM's capabilities",
        "Preparing a VM's capabilities for a snapshot",
    ]:
        Diagram.in_docs(CAPABILITIES, title).check(recorded)
    for title in [
        "Launching the network capability",
        "Resuming the network capability",
        "Preparing the network capability for a snapshot",
    ]:
        Diagram.in_docs(NETWORK, title).check(recorded)
