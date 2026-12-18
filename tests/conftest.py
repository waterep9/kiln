import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from fastapi.testclient import TestClient  # noqa: E402

from kiln.api import create_app  # noqa: E402
from kiln.blobs import BlobStore  # noqa: E402
from kiln.clock import ManualClock  # noqa: E402
from kiln.db import Database  # noqa: E402
from kiln.metrics import MetricRegistry  # noqa: E402
from kiln.store import Store  # noqa: E402


def build_store(tmp_path, clock=None, **kwargs):
    clock = clock or ManualClock(1_700_000_000.0)
    db = Database(str(tmp_path / "kiln.db"))
    blobs = BlobStore(str(tmp_path / "blobs"))
    metrics = MetricRegistry("kiln")
    defaults = dict(
        retry_backoff=1.0,
        cache_keep_versions=3,
        cache_quota_bytes=1024 * 1024,
        max_cache_bytes=64 * 1024,
        max_artifact_bytes=128 * 1024,
    )
    defaults.update(kwargs)
    store = Store(db, clock=clock, metrics=metrics, blobs=blobs, **defaults)
    return SimpleNamespace(store=store, db=db, blobs=blobs, metrics=metrics, clock=clock, tmp=tmp_path)


@pytest.fixture
def box(tmp_path):
    b = build_store(tmp_path)
    yield b
    b.db.close()


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("KILN_MAX_CACHE_BYTES", "65536")
    monkeypatch.setenv("KILN_MAX_ARTIFACT_BYTES", "131072")
    clock = ManualClock(1_700_000_000.0)
    db_path = tmp_path / "kiln.db"
    token_file = tmp_path / "admin.token"
    blob_dir = tmp_path / "blobs"
    app = create_app(
        db_path=str(db_path), token_file=str(token_file), blob_dir=str(blob_dir),
        clock=clock, start_worker=False,
    )
    with TestClient(app) as client:
        token = token_file.read_text(encoding="utf-8").strip()
        box = SimpleNamespace(
            client=client, app=app, clock=clock, token=token, db=app.state.db,
            store=app.state.store, tmp=tmp_path, blob_dir=blob_dir, token_file=token_file,
        )
        yield box
