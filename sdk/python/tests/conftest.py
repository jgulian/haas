import pytest
from sim.process import Process
from support.harness import FakeHarness


@pytest.fixture
def server(tmp_path):
    server = Process(
        "haas-api",
        database=tmp_path / "haas.sqlite",
        store=tmp_path / "store",
        log=tmp_path / "haas-api.log",
    )
    server.start()
    yield server
    server.stop()


@pytest.fixture
def harness(server):
    return FakeHarness(server.database)
