import pytest
from sim import scratch
from sim.postgres import ScratchDatabase

scratch.use()


@pytest.fixture
def database_url():
    """A fresh database for the test's processes to share, dropped after the test."""
    with ScratchDatabase() as url:
        yield url
