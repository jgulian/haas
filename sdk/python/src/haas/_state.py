"""The client's local state file, which lets a restarted program resume where it left off.
Start at `State`.
"""

import fcntl
import json
import os
from pathlib import Path
from typing import Any

from ._models import HaasError


class State:
    """The client's local state file: the IDs behind its keys, its log cursors, and answers
    not yet accepted. Rewritten atomically after every change, and locked so only one process
    uses it."""

    def __init__(self, path: str | Path, server: str) -> None:
        self._path = Path(path)
        # Held open for the client's lifetime; closing it releases the lock.
        self._lock = os.open(
            self._path.with_name(self._path.name + ".lock"), os.O_RDWR | os.O_CREAT
        )
        try:
            fcntl.flock(self._lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(self._lock)
            raise HaasError(f"Another process is using {self._path}") from None

        if self._path.exists():
            self._data = json.loads(self._path.read_text())
            if self._data["server"] != server:
                self.close()
                raise HaasError(
                    f"{self._path} belongs to {self._data['server']}, not {server}"
                )
        else:
            self._data = {
                "version": 1,
                "server": server,
                "idempotency_keys": {
                    "workspaces": {},
                    "threads": {},
                    "messages": {},
                    "interrupts": {},
                },
                "cursors": {},
                "answers": {},
            }

    def close(self) -> None:
        os.close(self._lock)

    def key(self, kind: str, name: str) -> int | None:
        return self._data["idempotency_keys"][kind].get(name)

    def set_key(self, kind: str, name: str, id: int) -> None:
        self._data["idempotency_keys"][kind][name] = id
        self._save()

    def cursor(self, thread_id: int) -> int:
        return self._data["cursors"].get(str(thread_id), 0)

    def set_cursor(self, thread_id: int, after: int) -> None:
        self._data["cursors"][str(thread_id)] = after
        self._save()

    def answers(self) -> dict[tuple[int, int], dict[str, Any]]:
        answers = {}
        for name, answer in self._data["answers"].items():
            thread_id, request_id = name.split("/")
            answers[(int(thread_id), int(request_id))] = answer
        return answers

    def set_answer(self, key: tuple[int, int], answer: dict[str, Any] | None) -> None:
        """Saves an answer before it is sent, or forgets it (None) once the server decided."""
        name = f"{key[0]}/{key[1]}"
        if answer is None:
            if self._data["answers"].pop(name, None) is None:
                return
        else:
            self._data["answers"][name] = answer
        self._save()

    def _save(self) -> None:
        temporary = self._path.with_name(self._path.name + ".tmp")
        with open(temporary, "w") as file:
            json.dump(self._data, file)
            file.flush()
            os.fsync(file.fileno())
        os.replace(temporary, self._path)
        directory = os.open(self._path.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
