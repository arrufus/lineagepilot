"""Fixtures that run the language server end to end over stdio, as the extension does.

The server is started with ``python -I -m lineagepilot_lsp``. Every test gets its own
copy of the fixture workspace, with the source files older than the manifest, so tests
can change files freely and staleness is deterministic.

Set LP_TEST_PYTHONS to several interpreters separated by os.pathsep to run the
end-to-end tests on each; by default they run on this interpreter only. Set
LP_TEST_SERVER to the VSIX's bundled/tool/lsp_server.py to test the packaged server
instead: then the interpreters need nothing installed, as for a user.
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from lsprotocol import types
from pygls.protocol.json_rpc import JsonRPCResponseMessage
from pytest_lsp import LanguageClient
from pytest_lsp.client import register_lsp_features

from lineagepilot_lsp import protocol
from lineagepilot_lsp.server import converter

REPO = Path(__file__).resolve().parents[3]


def frozen_defs(version: int) -> dict[str, Any]:
    path = REPO / "protocol" / f"v{version}" / "lineage-protocol.schema.json"
    return json.loads(path.read_text())["$defs"]


# Protocol 2, as 0.5.1 shipped it, the last release before it was frozen (LP-qs3): what a client
# that negotiated it validates what it receives with since protocol 3 (LP-jsw)
V2_DEFS = frozen_defs(2)
FIXTURE = REPO / "fixtures" / "pilot-shop"
CORE_FIXTURES = REPO / "packages" / "core" / "tests" / "fixtures" / "dbt"
WAIT_S = 60.0


async def review_when_read(client: Any, params: dict[str, Any], timeout: float = WAIT_S) -> Any:
    """A review once no reader is still reading: the review says which are still being read (task
    8.2). A reader still reading at ``timeout`` fails the test, rather than handing it a review
    that is not the one it waited for (LP-q9h)."""
    deadline = time.monotonic() + timeout
    while True:
        result = await client.request("lineage/reviewChanges", params)
        if "are still being read" not in result["markdown"]:
            return result
        if time.monotonic() > deadline:
            raise TimeoutError(f"readers were still reading after {timeout:.0f} s")
        await asyncio.sleep(0.2)


def settled(update: dict[str, Any]) -> bool:
    """The index is done, and so is every reader, which read in parallel and can finish in any
    order (task 8.2, LP-am9, LP-xg5)."""
    finished = ("done", "failed")
    readers = update["readers"]
    return not update["indexing"] and bool(readers) and all(r["stage"] in finished for r in readers)


BUNDLED_SERVER = os.environ.get("LP_TEST_SERVER")


def interpreters() -> list[str]:
    configured = os.environ.get("LP_TEST_PYTHONS")
    return [p for p in configured.split(os.pathsep) if p] if configured else [sys.executable]


def age_sources(root: Path, seconds: float = 3600) -> None:
    """The artifacts as just written, and every other file ``seconds`` older."""
    now = time.time()
    for path in root.rglob("*"):
        if path.is_file():
            stamp = now if "target" in path.relative_to(root).parts else now - seconds
            os.utime(path, (stamp, stamp))


@pytest.fixture
def workspace(tmp_path) -> Path:
    root = tmp_path / "pilot-shop"
    shutil.copytree(FIXTURE, root)
    age_sources(root)
    return root


def client_converter():
    """The server's converter, and custom responses kept as decoded JSON too."""
    c = converter()
    c.register_structure_hook(JsonRPCResponseMessage, lambda obj, cls: cls(**obj))
    return c


class Client(LanguageClient):
    """A pytest-lsp client that records index updates and watcher registrations."""

    def __init__(self) -> None:
        super().__init__(converter_factory=client_converter)
        register_lsp_features(self)
        self.updates: list[dict[str, Any]] = []
        self.registrations: list[types.Registration] = []
        self._update_event = asyncio.Event()

        @self.feature("lineage/indexUpdated")
        def on_update(client: Client, params: dict[str, Any]) -> None:
            client.updates.append(params)
            client._update_event.set()

        @self.feature(types.CLIENT_REGISTER_CAPABILITY)
        def on_register(client: Client, params: types.RegistrationParams) -> None:
            client.registrations.extend(params.registrations)

        @self.feature(types.CLIENT_UNREGISTER_CAPABILITY)
        def on_unregister(client: Client, params: types.UnregistrationParams) -> None:
            gone = {u.id for u in params.unregisterations}
            client.registrations[:] = [r for r in client.registrations if r.id not in gone]

        @self.feature(types.WORKSPACE_CODE_LENS_REFRESH)
        def on_lens_refresh(client: Client, params: None) -> None:
            client.lens_refreshes += 1

        self.lens_refreshes = 0

    async def wait_for_update(
        self, predicate: Callable[[dict[str, Any]], bool], timeout: float = WAIT_S
    ) -> dict[str, Any]:
        """The first index update, received or still to come, that matches."""
        seen = 0
        deadline = asyncio.get_running_loop().time() + timeout
        while True:
            for update in self.updates[seen:]:
                if predicate(update):
                    return update
            seen = len(self.updates)
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                last = self.updates[-1] if self.updates else None
                raise TimeoutError(f"no matching index update; the last was {last}")
            self._update_event.clear()
            try:
                await asyncio.wait_for(self._update_event.wait(), remaining)
            except asyncio.TimeoutError:
                pass

    async def ready(self, generation: int = 1, timeout: float = WAIT_S) -> dict[str, Any]:
        """The status once index run ``generation`` is over."""
        return await self.wait_for_update(
            lambda u: u["generation"] == generation and not u["indexing"], timeout
        )

    async def request(self, method: str, params: Any = None) -> Any:
        return await asyncio.wait_for(
            self.protocol.send_request_async(method, {} if params is None else params), WAIT_S
        )

    def file_changed(self, path: Path, kind: types.FileChangeType = types.FileChangeType.Changed):
        self.workspace_did_change_watched_files(
            types.DidChangeWatchedFilesParams(
                changes=[types.FileEvent(uri=path.as_uri(), type=kind)]
            )
        )


def capabilities() -> types.ClientCapabilities:
    return types.ClientCapabilities(
        workspace=types.WorkspaceClientCapabilities(
            did_change_watched_files=types.DidChangeWatchedFilesClientCapabilities(
                dynamic_registration=True, relative_pattern_support=True
            ),
            code_lens=types.CodeLensWorkspaceClientCapabilities(refresh_support=True),
        ),
    )


@pytest.fixture(params=interpreters(), ids=lambda p: Path(p).name)
def server_python(request) -> str:
    return request.param


@pytest_asyncio.fixture
async def start(server_python, workspace, tmp_path):
    """Factory: start a server on the workspace and initialise it."""
    clients: list[Client] = []

    async def start_server(
        root: Path | None = None,
        options: dict[str, Any] | None = None,
        caps: types.ClientCapabilities | None = None,
    ) -> tuple[Client, types.InitializeResult]:
        root = root or workspace
        client = Client()
        if BUNDLED_SERVER:
            await client.start_io(server_python, "-I", BUNDLED_SERVER)
        else:
            await client.start_io(server_python, "-I", "-m", "lineagepilot_lsp")
        clients.append(client)
        init = {
            # Protocol 3, which the extension speaks; protocol 2 has its own tests (LP-jsw)
            "protocolVersions": [3],
            "projectRoot": str(root),
            "trusted": True,
            "storagePath": str(tmp_path / "storage"),
            "debounceMs": 100,
            **(options or {}),
        }
        # A server that never answers must fail the test, not hang the run
        result = await asyncio.wait_for(
            client.initialize_session(
                types.InitializeParams(
                    capabilities=caps or capabilities(),
                    root_uri=root.as_uri(),
                    workspace_folders=[types.WorkspaceFolder(uri=root.as_uri(), name=root.name)],
                    initialization_options=init,
                )
            ),
            WAIT_S,
        )
        return client, result

    yield start_server
    for client in clients:
        if client.stopped:
            continue
        try:
            await asyncio.wait_for(client.shutdown_session(), WAIT_S)
        except asyncio.TimeoutError:
            # Fail loudly rather than hang: the server did not exit after shutdown/exit
            if client._server is not None:
                client._server.kill()
            raise AssertionError("the server did not exit after shutdown") from None
        finally:
            await client.stop()


def validate_v2(type_name: str, value: Any) -> None:
    """Hold an answer to protocol 2's frozen schema, as a client that negotiated it validates it:
    a key or a value protocol 2 did not have is an error."""
    _validate_as(V2_DEFS, type_name, value)


def _validate_as(defs: dict[str, Any], type_name: str, value: Any) -> None:
    current = protocol.DEFS
    protocol.DEFS = defs
    try:
        protocol.validate(type_name, value)
    finally:
        protocol.DEFS = current
