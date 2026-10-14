import asyncio
from pathlib import Path

from sim.diagram import Diagram
from sim.vms import vm_crash, vm_life

ROOT = Path(__file__).resolve().parents[2]
HOLDER = ROOT / "src/workspace/holder.rs"
CAPABILITIES = ROOT / "src/capabilities/mod.rs"
NETWORK = ROOT / "src/capabilities/network/mod.rs"


def test_a_vm_is_built_saved_hibernated_and_woken(tmp_path: Path):
    recorded = asyncio.run(vm_life("codex").run(tmp_path, timeout=900))
    for title in [
        "Creating a VM for a new workspace",
        "Saving a running VM",
        "Hibernating a VM when its workspace goes idle",
        "Waking a hibernated VM",
    ]:
        Diagram.in_docs(HOLDER, title).check(recorded)
    for title in [
        "Launching a VM's capabilities",
        "Plugging a VM's capabilities",
        "Unplugging a VM's capabilities",
        "Closing a VM's capabilities",
    ]:
        Diagram.in_docs(CAPABILITIES, title).check(recorded)
    for title in [
        "Launching the network capability",
        "Plugging the network capability",
        "Unplugging the network capability",
        "Closing the network capability",
    ]:
        Diagram.in_docs(NETWORK, title).check(recorded)


def test_a_vm_is_restored_from_a_save_after_a_crash(tmp_path: Path):
    recorded = asyncio.run(vm_crash("codex").run(tmp_path, timeout=900))
    for title in [
        "Creating a VM for a new workspace",
        "Saving a running VM",
        "Restoring a VM from a save taken while it ran",
    ]:
        Diagram.in_docs(HOLDER, title).check(recorded)
    for title in [
        "Launching a VM's capabilities",
        "Plugging a VM's capabilities",
        "Unplugging a VM's capabilities",
    ]:
        Diagram.in_docs(CAPABILITIES, title).check(recorded)
    for title in [
        "Launching the network capability",
        "Plugging the network capability",
        "Unplugging the network capability",
    ]:
        Diagram.in_docs(NETWORK, title).check(recorded)
