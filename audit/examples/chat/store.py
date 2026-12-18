"""Local JSON storage for chat metadata that haas does not store itself."""

import json
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


@dataclass
class Chat:
    """Metadata for one chat conversation backed by a haas `session`."""

    session: int
    title: str
    created_at: str
    image: str | None
    """The name of the image the chat's workspace booted from, or `None` for haas's own."""

    def to_dict(self) -> dict[str, Any]:
        """Serializes this chat to a JSON-compatible dict."""
        return asdict(self)

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "Chat":
        """Deserializes a chat previously written by `to_dict`."""
        return cls(
            session=raw["session"],
            title=raw["title"],
            created_at=raw["created_at"],
            image=raw["image"],
        )


def new_chat(session: int, title: str, image: str | None) -> Chat:
    """Builds a `Chat` stamped with the current UTC time."""
    return Chat(
        session=session,
        title=title,
        created_at=datetime.now(timezone.utc).isoformat(),
        image=image,
    )


def load_chats(path: Path) -> list[Chat]:
    """Reads all saved chats from `path`, newest first. Returns an empty list if `path` does not
    exist yet."""
    if not path.exists():
        return []

    raw = json.loads(path.read_text())
    return [Chat.from_dict(entry) for entry in raw]


def find_chat(path: Path, session: int) -> Chat | None:
    """Returns the saved chat for `session`, or `None` if it is not in `path`."""
    for chat in load_chats(path):
        if chat.session == session:
            return chat

    return None


def add_chat(path: Path, chat: Chat) -> None:
    """Prepends `chat` to the saved list in `path`."""
    chats = load_chats(path)
    chats.insert(0, chat)
    _write_chats(path, chats)


def set_title(path: Path, session: int, title: str) -> Chat | None:
    """Updates `session`'s title in `path` and returns the updated `Chat`, or `None` if not found."""
    chats = load_chats(path)
    for chat in chats:
        if chat.session == session:
            chat.title = title
            _write_chats(path, chats)
            return chat

    return None


def _write_chats(path: Path, chats: list[Chat]) -> None:
    """Atomically writes `chats` as JSON to `path`."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(f"{path.suffix}.tmp")
    temporary.write_text(json.dumps([chat.to_dict() for chat in chats], indent=2))
    temporary.replace(path)
