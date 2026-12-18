"""演示种子与全新库上的 HTTP 端到端校验。"""

from __future__ import annotations

import json
import time
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from helpers import auth
from kiln import security
from kiln.api import create_app
from kiln.db import Database
from kiln.errors import Conflict
from kiln.seed import seed_demo


@pytest.fixture
def seeded(tmp_path):
    db_path = tmp_path / "kiln.db"
    blob_dir = tmp_path / "blobs"
    token_file = tmp_path / "admin.token"
    summary = seed_demo(str(db_path), str(blob_dir), str(token_file))
    return SimpleNamespace(summary=summary, tmp=tmp_path, db_path=db_path,
                           token_file=token_file, blob_dir=blob_dir)


def open_app(seeded):
    return create_app(db_path=str(seeded.db_path), token_file=str(seeded.token_file),
                      blob_dir=str(seeded.blob_dir), start_worker=False)


class TestSeedData:
    def test_summary_counts(self, seeded):
        s = seeded.summary
        assert len(s["pipelines"]) == 4
        assert len(s["runs"]) == 10
        assert set(s["tokens"]) == {"bootstrap-admin", "demo-readonly", "ci-bot",
                                    "release-manager", "observer"}
        assert set(s["runners"]) == {"linux-01", "gpu-01", "mac-01"}

    def test_tokens_file_written(self, seeded):
        payload = json.loads((seeded.tmp / "demo_tokens.json").read_text(encoding="utf-8"))
        assert payload["admin"].startswith("sk_")
        assert set(payload["keys"]) == {"bootstrap-admin", "demo-readonly", "ci-bot",
                                        "release-manager", "observer"}
        assert payload["runners"]["linux-01"]["token"].startswith("rk_")

    def test_database_state(self, seeded):
        db = Database(str(seeded.db_path))
        try:
            counts = db.table_counts()
            assert counts["pipelines"] == 4
            assert counts["pipeline_versions"] == 4
            assert counts["runs"] == 10
            assert counts["runners"] == 3
            assert counts["artifacts"] == 5
            assert counts["cache_entries"] == 3
            assert counts["cache_pointers"] == 2
            assert counts["cache_staging"] == 0
            assert counts["api_keys"] == 5
            runs = {r["status"]: int(r["n"]) for r in db.query(
                "SELECT status, COUNT(*) AS n FROM runs GROUP BY status")}
            assert runs == {"success": 3, "failed": 1, "cancelled": 1, "running": 2, "queued": 3}
            jobs = {r["status"]: int(r["n"]) for r in db.query(
                "SELECT status, COUNT(*) AS n FROM jobs GROUP BY status")}
            assert jobs == {"awaiting_approval": 1, "blocked": 5, "cancelled": 6, "failed": 1,
                            "queued": 3, "running": 1, "skipped": 3, "success": 14}
            assert counts["job_logs"] == 46
            chain = security.verify_audit_chain(db)
            assert chain["ok"] is True and chain["checked"] == 62
        finally:
            db.close()

    def test_seed_requires_empty_database(self, seeded):
        with pytest.raises(Conflict):
            seed_demo(str(seeded.db_path), str(seeded.blob_dir), str(seeded.token_file))

    def test_running_job_lease_alive_after_seed(self, seeded):
        db = Database(str(seeded.db_path))
        try:
            row = db.one("SELECT lease_until, note FROM jobs WHERE status='running'")
            assert row is not None
            assert float(row["lease_until"]) > time.time() + 30
        finally:
            db.close()


class TestSeedOverHttp:
    def test_overview_and_lists(self, seeded):
        app = open_app(seeded)
        admin = seeded.summary["tokens"]["bootstrap-admin"]
        with TestClient(app) as client:
            ov = client.get("/api/overview", headers=auth(admin)).json()
            assert ov["pipelines_total"] == 4
            assert ov["runs_total"] == 10
            assert ov["awaiting_approvals"][0]["run_id"] == seeded.summary["runs"]["web_awaiting_approval"]
            assert ov["runners"]["total"] == 3 and ov["runners"]["online"] == 2
            pipes = client.get("/api/pipelines", headers=auth(admin)).json()["items"]
            assert [(p["project"], p["name"]) for p in pipes] == [
                ("acme", "lib-core"), ("acme", "ml-train"), ("acme", "nightly"), ("acme", "web-app"),
            ]
            runs_view = client.get("/api/runs", headers=auth(admin)).json()
            assert runs_view["total"] == 10
            assert runs_view["items"][0]["created_at"] >= runs_view["items"][-1]["created_at"]

    def test_run_details(self, seeded):
        runs = seeded.summary["runs"]
        app = open_app(seeded)
        admin = seeded.summary["tokens"]["bootstrap-admin"]
        with TestClient(app) as client:
            green = client.get(f"/api/runs/{runs['web_green']}", headers=auth(admin)).json()
            assert green["status"] == "success"
            statuses = {j["name"]: j["status"] for j in green["jobs"]}
            assert statuses == {"docs": "skipped", "build": "success", "test": "success",
                                "package": "success", "deploy": "success"}
            assert len(green["artifacts"]) == 2

            failed = client.get(f"/api/runs/{runs['web_failed']}", headers=auth(admin)).json()
            assert failed["status"] == "failed"
            build = next(j for j in failed["jobs"] if j["name"] == "build")
            assert build["attempt"] == 2 and build["exit_code"] == 1
            assert {j["name"]: j["status"] for j in failed["jobs"]}["test"] == "cancelled"

            superseded = client.get(f"/api/runs/{runs['ml_superseded']}", headers=auth(admin)).json()
            assert superseded["status"] == "cancelled"
            assert superseded["reason"] == "superseded"
            assert superseded["superseded_by"] == runs["ml_superseding"]

            running = client.get(f"/api/runs/{runs['web_running']}", headers=auth(admin)).json()
            assert running["status"] == "running"
            assert {j["name"]: j["status"] for j in running["jobs"]}["test"] == "running"

            awaiting = client.get(f"/api/runs/{runs['web_awaiting_approval']}", headers=auth(admin)).json()
            assert awaiting["status"] == "running"
            assert awaiting["awaiting_approval"]

    def test_logs_and_artifacts_download(self, seeded):
        runs = seeded.summary["runs"]
        app = open_app(seeded)
        admin = seeded.summary["tokens"]["bootstrap-admin"]
        with TestClient(app) as client:
            green = client.get(f"/api/runs/{runs['web_green']}", headers=auth(admin)).json()
            build = next(j for j in green["jobs"] if j["name"] == "build")
            logs = client.get(f"/api/runs/{runs['web_green']}/jobs/{build['id']}/logs",
                              headers=auth(admin)).json()
            joined = "".join(l["text"] for l in logs["lines"])
            assert "npm run build" in joined and "built in" in joined
            dist = next(a for a in green["artifacts"] if a["name"] == "dist")
            r = client.get(f"/api/artifacts/{dist['id']}/download", headers=auth(admin))
            assert r.status_code == 200 and b"acme web-app" in r.content

    def test_cache_view(self, seeded):
        pipes = seeded.summary["pipelines"]
        web_id = pipes[0].split("(")[1].rstrip(")")
        app = open_app(seeded)
        admin = seeded.summary["tokens"]["bootstrap-admin"]
        with TestClient(app) as client:
            view = client.get(f"/api/pipelines/{web_id}/cache", headers=auth(admin)).json()
            assert [p["name"] for p in view["pointers"]] == ["npm"]
            assert view["pointers"][0]["branch"] == "main"
            assert len(view["entries"]) == 2

    def test_approval_flow_with_release_manager_key(self, seeded):
        tokens = seeded.summary["tokens"]
        run_id = seeded.summary["runs"]["web_awaiting_approval"]
        app = open_app(seeded)
        with TestClient(app) as client:
            admin_run = client.get(f"/api/runs/{run_id}", headers=auth(tokens["bootstrap-admin"])).json()
            gate = admin_run["awaiting_approval"][0]
            denied = client.post(f"/api/runs/{run_id}/jobs/{gate}/approve",
                                 json={"decision": "approve"}, headers=auth(tokens["demo-readonly"]))
            assert denied.status_code == 403
            ok = client.post(f"/api/runs/{run_id}/jobs/{gate}/approve",
                             json={"decision": "approve", "note": "同意发布"},
                             headers=auth(tokens["release-manager"]))
            assert ok.status_code == 200
            assert ok.json()["status"] == "success"

    def test_ci_bot_can_trigger_but_readonly_cannot(self, seeded):
        web_id = seeded.summary["pipelines"][0].split("(")[1].rstrip(")")
        tokens = seeded.summary["tokens"]
        app = open_app(seeded)
        with TestClient(app) as client:
            body = {"commit_sha": "a1b2c3d4e5", "branch": "main", "changed_paths": ["README.md"]}
            denied = client.post(f"/api/pipelines/{web_id}/trigger", json=body,
                                 headers=auth(tokens["demo-readonly"]))
            assert denied.status_code == 403
            ok = client.post(f"/api/pipelines/{web_id}/trigger", json=body,
                             headers=auth(tokens["ci-bot"]))
            assert ok.status_code == 201
            created = ok.json()
            assert {j["name"]: j["status"] for j in created["jobs"]}["docs"] == "queued"

    def test_observer_metrics_and_audit(self, seeded):
        tokens = seeded.summary["tokens"]
        app = open_app(seeded)
        with TestClient(app) as client:
            m = client.get("/metrics", headers=auth(tokens["observer"]))
            assert m.status_code == 200
            # 计数器是进程内的（重启后归零），gauges 反映库内真实状态
            assert "kiln_runs_active 5" in m.text
            assert "kiln_jobs_awaiting_approval 1" in m.text
            assert "kiln_jobs_queued 3" in m.text
            assert "kiln_runners_online 2" in m.text
            v = client.get("/api/audit/verify", headers=auth(tokens["observer"])).json()
            assert v["ok"] is True and v["checked"] == 62
