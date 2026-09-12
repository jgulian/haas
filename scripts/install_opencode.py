"""Install the pinned official OpenCode executable, without npm."""

import hashlib
import io
import json
from pathlib import Path
import platform
import subprocess
import tarfile
from urllib.request import urlopen
import zipfile

ROOT = Path(__file__).resolve().parents[1]


def install():
    release = json.loads(
        (ROOT / "third_party" / "opencode" / "release.json").read_text()
    )
    package = json.loads((ROOT / "package.json").read_text())
    version = release["version"]
    if package["dependencies"]["@opencode-ai/plugin"] != version:
        raise RuntimeError("OpenCode and its plugin SDK must use the same version")
    machine = platform.machine().lower()
    arch = {"x86_64": "x64", "amd64": "x64", "aarch64": "arm64", "arm64": "arm64"}.get(
        machine
    )
    target = f"{platform.system().lower()}-{arch}"
    if target not in release["assets"]:
        raise RuntimeError(
            f"Unsupported platform: {target}; use --opencode-bin with your own build"
        )
    binary = ROOT / ".haas" / "bin" / "opencode"
    if binary.exists():
        installed = subprocess.run(
            [str(binary), "--version"], capture_output=True, text=True, timeout=15
        )
        if installed.returncode == 0 and installed.stdout.strip() == version:
            print(f"OpenCode {version} is already installed")
            return
    asset = release["assets"][target]
    url = f"https://github.com/anomalyco/opencode/releases/download/v{version}/{asset['name']}"
    print(f"Downloading OpenCode {version} ({target})", flush=True)
    with urlopen(url, timeout=120) as response:
        data = response.read()
    if hashlib.sha256(data).hexdigest() != asset["sha256"]:
        raise RuntimeError("OpenCode download checksum mismatch")
    if asset["name"].endswith(".zip"):
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            (name,) = [
                name for name in archive.namelist() if Path(name).name == "opencode"
            ]
            executable = archive.read(name)
    else:
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as archive:
            (member,) = [
                member
                for member in archive.getmembers()
                if member.isfile() and Path(member.name).name == "opencode"
            ]
            executable = archive.extractfile(member).read()
    binary.parent.mkdir(parents=True, exist_ok=True)
    temporary = binary.with_suffix(".download")
    try:
        temporary.write_bytes(executable)
        temporary.chmod(0o755)
        temporary.replace(binary)
    finally:
        temporary.unlink(missing_ok=True)
    print(f"Installed {binary}")


if __name__ == "__main__":
    install()
