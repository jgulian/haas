"""Answers a thread's model calls through any endpoint that serves the OpenAI Responses API, such
as OpenAI or OpenRouter, paid by API key or by the user's ChatGPT plan. Needs the `openai` extra,
`pip install openhaas[openai]`, so `haas` doesn't import it. Start at `OpenAIModel`.
"""

import base64
import hashlib
import json
import os
import secrets
import sys
import time
import uuid
import webbrowser
from asyncio import Lock, sleep
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlencode, urlparse

import httpx
from openai import AsyncOpenAI, AsyncStream

from ._models import ModelCall

__all__ = ["OpenAIModel"]

AUTHORIZE_URL = "https://auth.openai.com/api/accounts/authorize"
TOKEN_URL = "https://auth.openai.com/api/accounts/oauth/token"
RESOURCE = "https://api.openai.com/v1"
SCOPES = "openid profile email offline_access resource.invoke chatgpt.tokens.use.direct"
PLAN_USAGE_SCOPE = "chatgpt.tokens.use.direct"
REDIRECT_URI = "http://127.0.0.1:1455/auth/callback"
REFRESH_MARGIN = 60


class OpenAIModel:
    """A model behind a Responses API endpoint. Requests authenticate with `api_key`, which
    defaults to `OPENAI_API_KEY`, or with `sign_in_with_chatgpt` the user's ChatGPT plan pays for
    them; `base_url` is then OpenAI's, `https://api.openai.com/v1`.

    With `requests_per_minute`, calls start at least `60 / requests_per_minute` seconds apart,
    counted across every call through this instance but not across instances, so models sharing
    an endpoint's limit each need their share of it. The client's own retries of a refused
    request, such as a rate-limited one, are not paced.

    Any endpoint serving the Responses API works with a `base_url`, even one that stores no
    responses, such as OpenRouter: the harness resends the history it needs on every call.

    ```python
    model = OpenAIModel(
        "thinkingmachines/inkling",
        base_url="https://openrouter.ai/api/v1",
        api_key=os.environ["OPENROUTER_API_KEY"],
    )
    ```

    Errors:
    - ValueError: both `api_key` and `sign_in_with_chatgpt` were given.
    - openai.OpenAIError: neither was given and `OPENAI_API_KEY` is unset.
    - _ChatGPTSignIn's errors, with `sign_in_with_chatgpt`.
    """

    def __init__(
        self,
        name: str,
        *,
        base_url: str,
        api_key: str | None = None,
        sign_in_with_chatgpt: bool = False,
        requests_per_minute: float | None = None,
    ) -> None:
        if api_key is not None and sign_in_with_chatgpt:
            raise ValueError("pass api_key or sign_in_with_chatgpt, not both")
        self.name = name
        self._plan = sign_in_with_chatgpt
        credential = (
            _ChatGPTSignIn.load().access_token if sign_in_with_chatgpt else api_key
        )
        self._client = AsyncOpenAI(base_url=base_url, api_key=credential)
        self._interval = (
            None if requests_per_minute is None else 60 / requests_per_minute
        )
        # When the next call may start, as `time.monotonic()`.
        self._next_start = 0.0

    async def respond(self, call: ModelCall) -> list[dict[str, Any]]:
        """Stream the harness's request under this model's name and return its events as the
        endpoint sent them. The body goes as is, so fields this client doesn't know still reach
        the endpoint; ChatGPT plan usage also requires `store` off. With `requests_per_minute`, the
        call first waits for its turn.

        Errors:
        - openai.APIError: the endpoint refused the request or couldn't be reached, after the
          client's own retries.
        """
        body = {**call.body, "model": self.name, "stream": True}
        if self._plan:
            body["store"] = False
        if self._interval is not None:
            # Reserve the slot before sleeping, so concurrent calls take the ones after it.
            now = time.monotonic()
            start = max(now, self._next_start)
            self._next_start = start + self._interval
            await sleep(start - now)
        stream = await self._client.post(
            "/responses",
            cast_to=dict[str, Any],
            body=body,
            stream=True,
            stream_cls=AsyncStream[dict[str, Any]],
        )
        return [event async for event in stream]


# Each session file's one session in this process, shared by every model signed in with it:
# a refresh rotates the refresh token, so a second copy would refresh with a spent one.
_SESSIONS: dict[Path, "_ChatGPTSignIn"] = {}


class _ChatGPTSignIn:
    """This host's Sign in with ChatGPT session, granted the user's plan usage: OpenAI's OAuth
    client issued to it, the tokens, and the host ID OpenAI attributes usage to. Kept in
    `~/.config/openhaas/chatgpt.json`; delete the file to sign in again.

    The ID token is stored for later sign-ins but not verified: it comes straight from the token
    endpoint over TLS, and nothing here reads identity from it.
    """

    def __init__(self, path: Path, record: dict[str, Any]) -> None:
        self._path = path
        self._record = record
        self._lock = Lock()

    @classmethod
    def load(cls) -> "_ChatGPTSignIn":
        """This process's session: the saved one, or a new one after signing in through the
        browser.

        Errors:
        - OSError: the session file can't be read or written, or port 1455 is taken.
        - httpx.HTTPError: the token endpoint refused the code or couldn't be reached.
        - PermissionError: the user denied the sign-in or didn't grant plan usage.
        """
        path = Path.home() / ".config/openhaas/chatgpt.json"
        if path not in _SESSIONS:
            if path.exists():
                session = cls(path, json.loads(path.read_text()))
            else:
                session = cls(path, {"host_id": f"urn:uuid:{uuid.uuid4()}"})
                session._sign_in()
            _SESSIONS[path] = session
        return _SESSIONS[path]

    def _sign_in(self) -> None:
        """Steps:
        1. Wait on the loopback callback while the user signs in and approves plan usage in the
           browser, which registers a new OAuth client for this host.
        2. Exchange the code for tokens under the issued client and save them.
        """
        verifier = secrets.token_urlsafe(64)
        challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest())
        state = secrets.token_urlsafe(32)
        query = {
            "client_id": "dynamic_agent_client",
            "agent_name_hint": "OpenHaaS",
            "ext_agent_host_id": self._record["host_id"],
            "response_type": "code",
            "redirect_uri": REDIRECT_URI,
            "scope": SCOPES,
            "resource": RESOURCE,
            "state": state,
            "nonce": secrets.token_urlsafe(32),
            "code_challenge_method": "S256",
            "code_challenge": challenge.rstrip(b"=").decode(),
        }
        url = f"{AUTHORIZE_URL}?{urlencode(query)}"
        callback = _callback(url)
        if callback.get("state") != state:
            raise PermissionError(
                "the sign-in callback's state doesn't match this attempt"
            )
        if "error" in callback:
            raise PermissionError(f"ChatGPT sign-in failed: {callback['error']}")
        self._record["client_id"] = callback["client_id"]
        response = httpx.post(
            TOKEN_URL,
            data={
                "grant_type": "authorization_code",
                "client_id": callback["client_id"],
                "code": callback["code"],
                "code_verifier": verifier,
                "redirect_uri": REDIRECT_URI,
                "resource": RESOURCE,
            },
        )
        response.raise_for_status()
        self._save(response.json())

    async def access_token(self) -> str:
        """The current access token, refreshed first when it is about to expire. Refreshes are
        serialized within this process only.

        Errors:
        - httpx.HTTPError: the token endpoint refused the refresh or couldn't be reached; the
          saved session is unchanged. A refused refresh needs a new sign-in.
        - OSError: the refreshed session can't be saved.
        """
        async with self._lock:
            if time.time() > self._record["expires_at"] - REFRESH_MARGIN:
                async with httpx.AsyncClient() as client:
                    response = await client.post(
                        TOKEN_URL,
                        data={
                            "grant_type": "refresh_token",
                            "client_id": self._record["client_id"],
                            "refresh_token": self._record["refresh_token"],
                            "resource": RESOURCE,
                        },
                    )
                response.raise_for_status()
                self._save(response.json())
            return self._record["access_token"]

    def _save(self, tokens: dict[str, Any]) -> None:
        """Take the token endpoint's reply as the current tokens and write the session file
        atomically, readable only by the user.

        Errors:
        - PermissionError: the user didn't grant plan usage.
        - OSError: the file can't be written.
        """
        if PLAN_USAGE_SCOPE not in tokens["scope"].split():
            raise PermissionError(
                "ChatGPT plan usage wasn't granted; sign in and allow it"
            )
        self._record.update(
            id_token=tokens["id_token"],
            access_token=tokens["access_token"],
            refresh_token=tokens["refresh_token"],
            expires_at=time.time() + tokens["expires_in"],
        )
        self._path.parent.mkdir(parents=True, exist_ok=True)
        staging = self._path.with_suffix(".tmp")
        descriptor = os.open(staging, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(descriptor, "w") as file:
            json.dump(self._record, file)
        os.replace(staging, self._path)


def _callback(url: str) -> dict[str, str]:
    """Open `url` in the browser, also printing it for a browser elsewhere, and return the query
    of the first request to the loopback redirect.

    Errors:
    - OSError: port 1455 is taken.
    """
    query: dict[str, str] = {}

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            request = urlparse(self.path)
            if request.path != urlparse(REDIRECT_URI).path:
                self.send_error(404)
                return
            query.update(
                {key: values[0] for key, values in parse_qs(request.query).items()}
            )
            page = b"OpenHaaS: sign-in finished, you can close this tab."
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(page)))
            self.end_headers()
            self.wfile.write(page)

        def log_message(self, format, *args):
            pass

    with HTTPServer(("127.0.0.1", 1455), Handler) as server:
        print(f"Sign in with ChatGPT: {url}", file=sys.stderr)
        webbrowser.open(url)
        while not query:
            server.handle_request()
    return query
