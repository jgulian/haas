import pytest
from support.harness import FakeHarness
from support.server import Server


@pytest.fixture
def server(tmp_path):
    server = Server(tmp_path)
    server.start()
    yield server
    server.stop()


@pytest.fixture
def harness(server):
    return FakeHarness(server.database)
