import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


@pytest.fixture()
def client(tmp_path, monkeypatch):
    """每个用例独立 DATA_DIR，并重新导入 app 保证存储干净。"""
    data_dir = tmp_path / "data"
    monkeypatch.setenv("WAL_DATA_DIR", str(data_dir))

    import importlib

    import app.main as main
    importlib.reload(main)
    from fastapi.testclient import TestClient

    with TestClient(main.app) as c:
        c._main_module = main  # type: ignore[attr-defined]
        yield c
