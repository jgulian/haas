import pytest
from sim import scratch
from sim.postgres import ScratchDatabase
from sim.process import Process
from support.harness import FakeHarness

scratch.use()


@pytest.fixture
def server(tmp_path):
    with ScratchDatabase() as database:
        server = Process.service("api", "haas-api", tmp_path, database)
        try:
            server.start()
            yield server
        finally:
            server.stop()


@pytest.fixture
def harness(server):
    return FakeHarness(server.database)
