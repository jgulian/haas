import asyncio
from pathlib import Path

from sim.diagram import Diagram
from sim.vms import vm_crash, vm_life

ROOT = Path(__file__).resolve().parents[2]
CLAIM = ROOT / "src/workspace/claim.rs"
CAPABILITIES = ROOT / "src/capabilities/mod.rs"
NETWORK = ROOT / "src/capabilities/network/mod.rs"


def test_a_vm_is_built_saved_hibernated_and_woken(tmp_path: Path):
    recorded = asyncio.run(vm_life("codex").run(tmp_path))
    for title in [
        "Creating a VM for a new workspace",
        "Saving a running VM",
        "Hibernating a VM when its workspace goes idle",
        "Waking a hibernated VM",
    ]:
        Diagram.in_docs(CLAIM, title).check(recorded)
    for title in [
        "Launching a VM's capabilities",
        "Resuming a VM's capabilities",
        "Preparing a VM's capabilities for a snapshot",
        "Closing a VM's capabilities",
    ]:
        Diagram.in_docs(CAPABILITIES, title).check(recorded)
    for title in [
        "Launching the network capability",
        "Resuming the network capability",
        "Preparing the network capability for a snapshot",
        "Closing the network capability",
    ]:
        Diagram.in_docs(NETWORK, title).check(recorded)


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
