"""Load single-turn OpenCode exports into executable replay scripts."""

from dataclasses import dataclass
import json
from pathlib import Path
from .steps import CallTool, Part, Reasoning, Step, Text, ToolFailure, ToolSuccess


@dataclass(frozen=True)
class Recording:
    prompt: str
    agents: dict[str, list[Step]]
    tools: dict[str, list[str]]
    final_text: str
    adjustments: tuple[str, ...]

    @property
    def tool_count(self) -> int:
        return sum(
            isinstance(part, CallTool)
            for steps in self.agents.values()
            for step in steps
            for part in step.parts
        )

    def write_plugin(self, path: Path, base_plugin: Path) -> Path:
        """Opt-in replay wrapper: all recorded tools forward opaque arguments."""
        path.write_text(
            f"import {{ HaasPlugin }} from {json.dumps(base_plugin.resolve().as_uri())};\n"
            "export const ReplayPlugin = (input) => HaasPlugin(input, "
            + json.dumps({"replayTools": self.tools})
            + ");\n"
        )
        return path


def load_opencode(
    path: Path,
    *,
    merge_incomplete_steps: bool = False,
    omit_tool_attachments: bool = False,
) -> Recording:
    """Preserve explicit model steps, batching, text, reasoning, and tool results.

    Only one user turn is supported. Incomplete tool-call steps are rejected unless
    explicitly merged into the following step of the same assistant message.
    Attachments are rejected unless explicit text-only replay is requested.
    This consumes exported results, not raw provider requests or timing data.
    """
    data = json.loads(path.read_text())
    messages = data["messages"]
    users = [m for m in messages if m["info"]["role"] == "user"]
    if len(users) != 1 or messages[0] is not users[0]:
        raise ValueError(f"{path.name}: expected one initial user message")
    if any(p["type"] != "text" for p in users[0]["parts"]):
        raise ValueError("Only text user prompts are supported")
    prompt = "\n".join(p["text"] for p in users[0]["parts"])
    agents: dict[str, list[Step]] = {}
    tools: dict[str, set[str]] = {}
    adjustments: list[str] = []
    final_text = ""

    for message in messages[1:]:
        info = message["info"]
        if info["role"] != "assistant":
            raise ValueError(f"Unsupported message role: {info['role']}")
        agent = info["agent"]
        parts: list[Part] | None = None
        carry: list[Part] | None = None
        steps: list[Step] = []
        for part in message["parts"]:
            kind = part["type"]
            if kind == "step-start":
                if parts is not None:
                    raise ValueError(f"{info['id']}: nested step-start")
                parts = carry if carry is not None else []
                carry = None
                continue
            if parts is None:
                raise ValueError(f"{info['id']}: {kind} outside a model step")
            if kind == "step-finish":
                finish = part["reason"]
                has_tools = any(isinstance(p, CallTool) for p in parts)
                if finish == "tool-calls" and not has_tools:
                    if not merge_incomplete_steps:
                        raise ValueError(
                            f"{info['id']}: tool-calls finish without recorded calls"
                        )
                    carry = parts
                    adjustments.append(
                        f"{info['id']}: merged incomplete tool-call step into following step"
                    )
                elif finish not in ("stop", "tool-calls") or (
                    finish == "stop" and has_tools
                ):
                    raise ValueError(
                        f"{info['id']}: unsupported step finish {finish!r}"
                    )
                else:
                    steps.append(Step(parts=parts))
                parts = None
                continue
            if kind == "text":
                parts.append(Text(text=part["text"]))
            elif kind == "reasoning":
                parts.append(Reasoning(text=part["text"]))
            elif kind == "tool":
                state = part["state"]
                if state.get("attachments"):
                    if not omit_tool_attachments:
                        raise ValueError(
                            "Tool attachments require explicit text-only replay"
                        )
                    adjustments.append(
                        f"{info['id']}: omitted {len(state['attachments'])} tool attachment(s) from {part['callID']}"
                    )
                arguments = state["input"]
                if not isinstance(arguments, dict):
                    raise ValueError("Tool arguments must be an object")
                if state["status"] == "completed":
                    result = ToolSuccess(state["output"])
                elif state["status"] == "error":
                    result = ToolFailure(state["error"])
                else:
                    raise ValueError(f"Unfinished tool: {part['tool']}")
                if not isinstance(
                    result.output
                    if isinstance(result, ToolSuccess)
                    else result.message,
                    str,
                ):
                    raise ValueError("Only text tool results are supported")
                tools.setdefault(part["tool"], set()).update(arguments)
                parts.append(
                    CallTool(name=part["tool"], arguments=arguments, result=result)
                )
            else:
                raise ValueError(f"Unsupported part type: {kind}")
        if parts is not None or carry is not None:
            raise ValueError(f"{info['id']}: unfinished step at message boundary")
        if not steps:
            raise ValueError(f"{info['id']}: no complete model steps")
        agents.setdefault(agent, []).extend(steps)
        final_text = "".join(p.text for p in steps[-1].parts if isinstance(p, Text))

    if not agents or not final_text:
        raise ValueError("Recording has no final text response")
    return Recording(
        prompt,
        agents,
        {name: sorted(keys) for name, keys in tools.items()},
        final_text,
        tuple(adjustments),
    )
