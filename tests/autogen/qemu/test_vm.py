"""Exercise the prototype's control protocol without host virtualization tools."""

import json
import socket
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor

import pytest

from src.executor_worker.executors.qemu import vm


@pytest.mark.parametrize("fail", [False, True])
def test_qmp_negotiates_and_skips_events(tmp_path, fail):
    requests = []
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as server:
        server.bind(str(tmp_path / "qmp.sock"))
        server.listen()
        server.settimeout(5)

        def respond():
            connection, _ = server.accept()
            with connection, connection.makefile("rwb") as stream:
                connection.settimeout(5)
                stream.write(b'{"QMP": {}}\n')
                stream.flush()
                for index in range(2):
                    request = json.loads(stream.readline())
                    requests.append(request["execute"])
                    response = {"id": request["id"], "return": {"running": True}}
                    if fail and index == 1:
                        response = {"id": request["id"], "error": {"desc": "failed"}}
                    stream.write(b'{"event": "RESUME"}\n')
                    stream.write(json.dumps(response).encode() + b"\n")
                    stream.flush()

        with ThreadPoolExecutor() as pool:
            task = pool.submit(respond)
            if fail:
                with pytest.raises(RuntimeError, match="failed"):
                    vm.qmp(tmp_path, "query-status")
            else:
                assert vm.qmp(tmp_path, "query-status") == {"running": True}
            task.result(timeout=5)
    assert requests == ["qmp_capabilities", "query-status"]


def test_exclusive_prevents_second_owner_and_releases(tmp_path):
    with vm.exclusive(tmp_path):
        with pytest.raises(RuntimeError, match="already running"):
            with vm.exclusive(tmp_path):
                pytest.fail("Second owner acquired the VM")
    with vm.exclusive(tmp_path):
        pass


def test_corrupt_image_is_rejected(tmp_path):
    image = tmp_path / "base.qcow2"
    image.write_bytes(b"incomplete download")
    with pytest.raises(RuntimeError, match="checksum mismatch"):
        vm.verify_image(image)


def test_running_context_cleans_up_child_on_error(tmp_path, monkeypatch):
    for name in ("workspace.qcow2", "seed.img", "id_ed25519"):
        (tmp_path / name).touch()
    monkeypatch.setattr(vm, "require", lambda *names: None)
    popen = subprocess.Popen

    def fake_qemu(command, **kwargs):
        return popen([sys.executable, "-c", "import time; time.sleep(60)"], **kwargs)

    monkeypatch.setattr(vm.subprocess, "Popen", fake_qemu)
    with pytest.raises(ValueError, match="caller failed"):
        with vm.running_vm(tmp_path, accelerator="tcg") as child:
            assert child.poll() is None
            with pytest.raises(RuntimeError, match="already running"):
                with vm.exclusive(tmp_path):
                    pytest.fail("Live VM did not hold its lock")
            raise ValueError("caller failed")
    assert child.poll() is not None
    with vm.exclusive(tmp_path):
        pass
