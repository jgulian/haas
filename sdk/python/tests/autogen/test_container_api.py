import httpx
import pytest
from haas import Haas, Session


@pytest.mark.containers
def test_sdk_reports_server_errors(haas_url, tmp_path):
    client = Haas(base_url=haas_url)
    try:
        session = Session(client, "missing", "missing")
        with pytest.raises(httpx.HTTPStatusError) as error:
            session.send("hello")
        assert error.value.response.status_code == 404
        with pytest.raises(httpx.HTTPStatusError) as error:
            session.listen()
        assert error.value.response.status_code == 404
        with pytest.raises(httpx.HTTPStatusError) as error:
            session.stop()
        assert error.value.response.status_code == 404

        archive = tmp_path / "empty.tar.gz"
        archive.write_bytes(b"")
        with pytest.raises(httpx.HTTPStatusError) as error:
            client.sessions.create(archive=archive)
        assert error.value.response.status_code == 400
    finally:
        client.close()
