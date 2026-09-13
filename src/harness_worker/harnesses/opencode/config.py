"""OpenCode-specific configuration and environment generation."""

from dataclasses import dataclass
import json
import os
from pathlib import Path


@dataclass(frozen=True)
class OpenCodeConfig:
    state_dir: Path
    binary: Path
    plugin: Path
    coordinator_url: str


def prepare(settings: OpenCodeConfig):
    state = settings.state_dir.resolve()
    workspace = state / "harness"
    workspace.mkdir(parents=True, exist_ok=True)
    binary = settings.binary.resolve()
    if not binary.exists():
        raise RuntimeError("OpenCode is missing. Run bun run setup first.")
    plugin = settings.plugin.resolve()
    if not plugin.exists():
        raise RuntimeError("The plugin bundle is missing. Run bun run build first.")
    config = {
        "plugin": [plugin.as_uri()],
        "autoupdate": False,
        "share": "disabled",
        "model": "haas/main",
        "small_model": "haas/small",
        "provider": {
            "haas": {
                "npm": "@ai-sdk/openai-compatible",
                "name": "Haas gateway",
                "options": {
                    "baseURL": f"{settings.coordinator_url.rstrip('/')}/internal/llm/v1",
                    "apiKey": "haas",
                },
                "models": {"main": {"name": "main"}, "small": {"name": "small"}},
            }
        },
        "permission": {"*": "allow", "task": "deny"},
    }
    config_path = state / "opencode.json"
    config_path.write_text(json.dumps(config, indent=2) + "\n")
    config_path.chmod(0o600)
    env = {
        **os.environ,
        "OPENCODE_CONFIG": str(config_path),
        "OPENCODE_DISABLE_PROJECT_CONFIG": "true",
        "OPENCODE_DISABLE_CLAUDE_CODE": "true",
        "HAAS_COORDINATOR_URL": settings.coordinator_url,
        "XDG_CONFIG_HOME": str(state / "config"),
        "XDG_DATA_HOME": str(state / "data"),
        "XDG_CACHE_HOME": str(state / "cache"),
        "XDG_STATE_HOME": str(state / "state"),
    }
    return workspace, binary, env
