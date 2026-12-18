"""鉴权、作用域、限流、请求体上限、幂等键、审计哈希链、总览与指标。"""

from __future__ import annotations

import json
from contextlib import contextmanager
from types import SimpleNamespace

import pytest
from conftest import build_store
from fastapi.testclient import TestClient

from helpers import auth, claim, complete, create_key, create_pipeline, register, simple_jobs, trigger
from kiln.api import create_app
from kiln.clock import ManualClock
from kiln import security


@contextmanager
def custom_env(tmp_path, monkeypatch, **envvars):
    for key, value in envvars.items():
        monkeypatch.setenv(key, str(value))
    clock = ManualClock(1_700_000_000.0)
    token_file = tmp_path / "admin.token"
    app = create_app(
        db_path=str(tmp_path / "kiln.db"), token_file=str(token_file),
        blob_dir=str(tmp_path / "blobs"), clock=clock, start_worker=False,
    )
    with TestClient(app) as client:
        yield SimpleNamespace(
            client=client, token=token_file.read_text(encoding="utf-8").strip(),
            clock=clock, app=app, db=app.state.db, store=app.state.store,
        )


class TestBasics:
    def test_healthz(self, env):
        r = env.client.get("/healthz")
        assert r.status_code == 200
        body = r.json()
        assert body["status"] == "ok" and body["version"] == "1.0.0"
        assert body["worker_running"] is False

    def test_openapi_lists_routes(self, env):
        spec = env.client.get("/openapi.json").json()
        for path in ["/api/pipelines", "/api/pipelines/{pipeline_id}/trigger", "/api/runs/{run_id}",
                     "/api/runners/{runner_id}/claim", "/api/runners/{runner_id}/jobs/{job_id}/complete"]:
            assert path in spec["paths"], path

    def test_console_html(self, env):
        r = env.client.get("/")
        assert r.status_code == 200
        assert "text/html" in r.headers["content-type"]
        assert "Kiln" in r.text

    def test_favicon_no_content(self, env):
        assert env.client.get("/favicon.ico").status_code == 204

    def test_unknown_route_404(self, env):
        assert env.client.get("/api/nope", headers=auth(env.token)).status_code == 404


class TestAuthAndKeys:
    def test_missing_auth_401(self, env):
        r = env.client.get("/api/overview")
        assert r.status_code == 401 and r.json()["error"] == "unauthorized"

    @pytest.mark.parametrize("header", ["Token abc", "Bearer", "Bearer ", "Bearer nope", "Bearer sk_00000000.x"])
    def test_bad_auth_401(self, env, header):
        r = env.client.get("/api/overview", headers={"Authorization": header})
        assert r.status_code == 401

    def test_create_and_list_keys(self, env):
        created = env.client.post("/api/keys", json={"name": "ci", "scopes": ["read", "trigger"]},
                                  headers=auth(env.token))
        assert created.status_code == 201
        body = created.json()
        assert body["token"].startswith("sk_") and body["scopes"] == ["read", "trigger"]
        listed = env.client.get("/api/keys", headers=auth(env.token)).json()
        names = [k["name"] for k in listed["items"]]
        assert "ci" in names and "bootstrap-admin" in names
        assert body["token"] not in listed.__str__()
        assert "digest" not in listed.__str__()
        assert all(k["prefix"] for k in listed["items"])

    def test_duplicate_key_name_409(self, env):
        env.client.post("/api/keys", json={"name": "dup", "scopes": ["read"]}, headers=auth(env.token))
        r = env.client.post("/api/keys", json={"name": "dup", "scopes": ["read"]}, headers=auth(env.token))
        assert r.status_code == 409

    @pytest.mark.parametrize("scopes", [[], ["nope"], [""], ["read", "nope"]])
    def test_bad_scopes(self, env, scopes):
        r = env.client.post("/api/keys", json={"name": "k", "scopes": scopes}, headers=auth(env.token))
        assert r.status_code == 403

    def test_key_name_too_long(self, env):
        r = env.client.post("/api/keys", json={"name": "k" * 65, "scopes": ["read"]}, headers=auth(env.token))
        assert r.status_code == 403

    def test_revoke_key(self, env):
        token = create_key(env, "temp", ["read"])
        assert env.client.get("/api/overview", headers=auth(token)).status_code == 200
        key_id = env.db.scalar("SELECT id FROM api_keys WHERE name='temp'")
        r = env.client.delete(f"/api/keys/{key_id}", headers=auth(env.token))
        assert r.status_code == 200 and r.json()["revoked"] is True
        assert env.client.get("/api/overview", headers=auth(token)).status_code == 401
        r2 = env.client.delete(f"/api/keys/{key_id}", headers=auth(env.token))
        assert r2.status_code == 409
        assert env.client.delete("/api/keys/key_missing", headers=auth(env.token)).status_code == 404

    def test_key_management_requires_admin(self, env):
        token = create_key(env, "plain", ["read"])
        r = env.client.post("/api/keys", json={"name": "x", "scopes": ["read"]}, headers=auth(token))
        assert r.status_code == 403
        assert env.client.get("/api/keys", headers=auth(token)).status_code == 403


class TestScopes:
    def test_readonly_key(self, env):
        pid = create_pipeline(env)["pipeline"]["id"]
        tok = create_key(env, "ro", ["read"])
        assert env.client.get("/api/pipelines", headers=auth(tok)).status_code == 200
        assert env.client.get("/api/runs", headers=auth(tok)).status_code == 200
        assert env.client.get("/api/runners", headers=auth(tok)).status_code == 200
        assert env.client.post("/api/pipelines", json={
            "project": "acme", "name": "x", "spec": {"jobs": simple_jobs()}}, headers=auth(tok)).status_code == 403
        assert trigger(env, pid, token=tok).status_code == 403
        assert env.client.post("/api/runs/run_x/cancel", json={}, headers=auth(tok)).status_code == 403
        assert env.client.get("/api/audit", headers=auth(tok)).status_code == 403
        assert env.client.get("/metrics", headers=auth(tok)).status_code == 403

    def test_trigger_only_key(self, env):
        pid = create_pipeline(env)["pipeline"]["id"]
        tok = create_key(env, "ci", ["trigger"])
        assert trigger(env, pid, token=tok).status_code == 201
        assert env.client.get("/api/runs", headers=auth(tok)).status_code == 403
        assert env.client.post("/api/pipelines", json={
            "project": "acme", "name": "x", "spec": {"jobs": simple_jobs()}}, headers=auth(tok)).status_code == 403

    def test_approve_only_key(self, env):
        pid = create_pipeline(env, jobs=[{"name": "gate", "approval": True}])["pipeline"]["id"]
        tok = create_key(env, "rm", ["approve", "read"])
        run = trigger(env, pid, token=tok).status_code  # trigger 不在作用域
        assert run == 403
        run = trigger(env, pid).json()
        gate = run["jobs"][0]["id"]
        assert env.client.post(f"/api/runs/{run['id']}/jobs/{gate}/approve",
                               json={"decision": "approve"}, headers=auth(tok)).status_code == 200

    def test_pipelines_write_and_runners_write(self, env):
        p_writer = create_key(env, "pw", ["pipelines:write"])
        data = create_pipeline(env, token=p_writer)
        assert data["pipeline"]["id"]
        assert trigger(env, data["pipeline"]["id"], token=p_writer).status_code == 403
        r_writer = create_key(env, "rw", ["runners:write"])
        reg = register(env, name="rw-runner", token=r_writer)
        assert reg["runner_id"]
        assert env.client.get("/api/runners", headers=auth(r_writer)).status_code == 403

    def test_observer_key(self, env):
        tok = create_key(env, "obs", ["read", "audit:read", "metrics:read"])
        assert env.client.get("/api/audit", headers=auth(tok)).status_code == 200
        assert env.client.get("/api/audit/verify", headers=auth(tok)).status_code == 200
        assert env.client.get("/metrics", headers=auth(tok)).status_code == 200
        assert env.client.get("/api/overview", headers=auth(tok)).status_code == 200


class TestRateLimitAndBodyLimit:
    def test_rate_limit_429(self, tmp_path, monkeypatch):
        with custom_env(tmp_path, monkeypatch, KILN_RATE_CAPACITY=3, KILN_RATE_REFILL=0.001) as e:
            # 新 key 有独立桶：先在 admin 桶耗尽前创建
            other = create_key(e, "other", ["read"])
            assert e.client.get("/api/overview", headers=auth(e.token)).status_code == 200
            assert e.client.get("/api/overview", headers=auth(e.token)).status_code == 200
            r = e.client.get("/api/overview", headers=auth(e.token))
            assert r.status_code == 429
            assert r.json()["error"] == "rate_limited"
            assert int(r.headers["Retry-After"]) >= 1
            assert e.client.get("/api/overview", headers=auth(other)).status_code == 200

    def test_body_limit_413(self, tmp_path, monkeypatch):
        with custom_env(tmp_path, monkeypatch, KILN_MAX_BODY_BYTES=300, KILN_RATE_CAPACITY=1000) as e:
            r = e.client.post("/api/pipelines", json={
                "project": "acme", "name": "web", "description": "x" * 500,
                "spec": {"jobs": simple_jobs()}}, headers=auth(e.token))
            assert r.status_code == 413
            assert r.json()["error"] == "payload_too_large"
            # 小请求不受影响
            r2 = e.client.post("/api/pipelines", json={
                "project": "acme", "name": "web", "spec": {"jobs": simple_jobs()}},
                headers=auth(e.token))
            assert r2.status_code == 201


class TestIdempotency:
    def test_replay_same_run(self, env):
        pid = create_pipeline(env)["pipeline"]["id"]
        h = {"Idempotency-Key": "deploy-42"}
        first = trigger(env, pid, commit="abcdef1234567", headers=h)
        second = trigger(env, pid, commit="abcdef1234567", headers=h)
        assert first.status_code == second.status_code == 201
        assert first.json()["id"] == second.json()["id"]
        assert "Idempotent-Replay" not in first.headers
        assert second.headers.get("Idempotent-Replay") == "true"
        assert env.db.scalar("SELECT COUNT(*) FROM runs") == 1
        assert env.db.scalar("SELECT COUNT(*) FROM audit WHERE action='run.triggered'") == 1

    def test_replay_after_run_finished_returns_original(self, env):
        pid = create_pipeline(env)["pipeline"]["id"]
        h = {"Idempotency-Key": "k1"}
        first = trigger(env, pid, headers=h).json()
        runner = register(env)
        while True:
            jobs = claim(env, runner)
            if not jobs:
                break
            complete(env, runner, jobs[0], 0)
        done = env.client.get(f"/api/runs/{first['id']}", headers=auth(env.token)).json()
        assert done["status"] == "success"
        replay = trigger(env, pid, headers=h)
        assert replay.status_code == 201 and replay.headers["Idempotent-Replay"] == "true"
        assert replay.json()["id"] == first["id"]
        assert replay.json()["status"] == "queued"  # 重放的是当初的响应

    def test_same_key_different_body_409(self, env):
        pid = create_pipeline(env)["pipeline"]["id"]
        h = {"Idempotency-Key": "k2"}
        assert trigger(env, pid, commit="abcdef1234567", headers=h).status_code == 201
        r = trigger(env, pid, commit="1234567890abc", headers=h)
        assert r.status_code == 409
        assert "幂等键" in r.json()["message"]

    def test_same_key_different_path_409(self, env):
        p1 = create_pipeline(env, name="web")["pipeline"]["id"]
        p2 = create_pipeline(env, name="api")["pipeline"]["id"]
        h = {"Idempotency-Key": "k3"}
        assert trigger(env, p1, headers=h).status_code == 201
        assert trigger(env, p2, headers=h).status_code == 409

    def test_different_keys_create_two_runs(self, env):
        pid = create_pipeline(env)["pipeline"]["id"]
        a = trigger(env, pid, headers={"Idempotency-Key": "a"})
        b = trigger(env, pid, headers={"Idempotency-Key": "b"})
        assert a.json()["id"] != b.json()["id"]
        assert env.db.scalar("SELECT COUNT(*) FROM runs") == 2

    def test_key_too_long_400(self, env):
        pid = create_pipeline(env)["pipeline"]["id"]
        r = trigger(env, pid, headers={"Idempotency-Key": "x" * 129})
        assert r.status_code == 400 and r.json()["error"] == "bad_request"

    def test_replay_bypasses_concurrency_conflict(self, env):
        pid = create_pipeline(env, concurrency={"group_by": "pipeline", "cancel_in_progress": False})["pipeline"]["id"]
        h = {"Idempotency-Key": "same"}
        first = trigger(env, pid, headers=h)
        assert first.status_code == 201
        replay = trigger(env, pid, headers=h)
        assert replay.status_code == 201 and replay.json()["id"] == first.json()["id"]
        conflict = trigger(env, pid, headers={"Idempotency-Key": "other"})
        assert conflict.status_code == 409


class TestAudit:
    def test_verify_ok_and_list(self, env):
        pid = create_pipeline(env)["pipeline"]["id"]
        trigger(env, pid)
        v = env.client.get("/api/audit/verify", headers=auth(env.token)).json()
        assert v["ok"] is True and v["checked"] >= 2
        listing = env.client.get("/api/audit", params={"limit": 1}, headers=auth(env.token)).json()
        assert len(listing["items"]) == 1 and listing["items"][0]["action"] == "run.triggered"
        assert isinstance(listing["items"][0]["detail"], dict)
        filtered = env.client.get("/api/audit", params={"action": "pipeline.created"},
                                  headers=auth(env.token)).json()
        assert [i["action"] for i in filtered["items"]] == ["pipeline.created"]
        by_target = env.client.get("/api/audit", params={"target": pid}, headers=auth(env.token)).json()
        assert [i["target"] for i in by_target["items"]] == [pid]

    def test_tampered_detail_detected(self, env):
        pid = create_pipeline(env)["pipeline"]["id"]
        trigger(env, pid)
        ok = env.client.get("/api/audit/verify", headers=auth(env.token)).json()
        assert ok["ok"] is True
        target_id = env.db.scalar("SELECT id FROM audit ORDER BY id LIMIT 1")
        with env.db.write() as conn:
            conn.execute("UPDATE audit SET detail_json=? WHERE id=?", ('{"tampered":true}', target_id))
        v = env.client.get("/api/audit/verify", headers=auth(env.token)).json()
        assert v["ok"] is False and v["broken_at"] == target_id
        assert "篡改" in v["reason"] or "断链" in v["reason"]

    def test_tampered_hash_breaks_next_prev(self, env):
        pid = create_pipeline(env)["pipeline"]["id"]
        trigger(env, pid)
        first_id = env.db.scalar("SELECT id FROM audit ORDER BY id LIMIT 1")
        with env.db.write() as conn:
            conn.execute("UPDATE audit SET hash=? WHERE id=?", ("0" * 64, first_id))
        v = env.client.get("/api/audit/verify", headers=auth(env.token)).json()
        assert v["ok"] is False and v["broken_at"] == first_id

    def test_deleted_middle_record_detected(self, env):
        pid = create_pipeline(env)["pipeline"]["id"]
        trigger(env, pid)
        env.client.patch(f"/api/pipelines/{pid}", json={"description": "third audit"},
                         headers=auth(env.token))
        second_id = env.db.scalar("SELECT id FROM audit ORDER BY id LIMIT 1 OFFSET 1")
        third_id = env.db.scalar("SELECT id FROM audit ORDER BY id LIMIT 1 OFFSET 2")
        assert second_id and third_id
        with env.db.write() as conn:
            conn.execute("DELETE FROM audit WHERE id=?", (second_id,))
        v = env.client.get("/api/audit/verify", headers=auth(env.token)).json()
        assert v["ok"] is False and v["broken_at"] == third_id

    def test_audit_timestamps_rounded_for_recompute(self, env):
        pid = create_pipeline(env)["pipeline"]["id"]
        env.clock.advance(0.123456789)
        trigger(env, pid)
        assert env.client.get("/api/audit/verify", headers=auth(env.token)).json()["ok"] is True


class TestOverviewMetrics:
    def test_overview_shape(self, env):
        pid = create_pipeline(env, jobs=[
            {"name": "build", "commands": ["x"]},
            {"name": "deploy", "needs": ["build"], "approval": True},
        ])["pipeline"]["id"]
        run = trigger(env, pid).json()
        runner = register(env)
        job = claim(env, runner)[0]
        complete(env, runner, job, 0)
        env.client.post(f"/api/runners/{runner['runner_id']}/heartbeat", json={}, headers={"X-Runner-Token": runner["runner_token"]})
        ov = env.client.get("/api/overview", headers=auth(env.token)).json()
        assert ov["pipelines_total"] == 1 and ov["runs_total"] == 1
        assert ov["runs_by_status"]["running"] == 1
        assert ov["jobs_by_status"]["awaiting_approval"] == 1
        assert ov["queue_depth"] == 0
        assert ov["runners"]["total"] == 1 and ov["runners"]["online"] == 1
        assert ov["runners"]["busy_slots"] == 0
        assert ov["awaiting_approvals"][0]["job_name"] == "deploy"
        assert ov["awaiting_approvals"][0]["run_id"] == run["id"]
        assert ov["recent_runs"][0]["id"] == run["id"]
        assert ov["active_runs"][0]["id"] == run["id"]
        assert ov["cache"] == {"entries": 0, "bytes": 0}

    def test_metrics_text(self, env):
        pid = create_pipeline(env)["pipeline"]["id"]
        trigger(env, pid)
        r = env.client.get("/metrics", headers=auth(env.token))
        assert r.status_code == 200
        assert "text/plain" in r.headers["content-type"]
        text = r.text
        assert "kiln_runs_triggered_total 1" in text
        assert "kiln_jobs_queued 1" in text
        assert "kiln_runs_active 1" in text
        assert "kiln_http_requests_total" in text
        assert "kiln_http_request_duration_ms_bucket" in text
        assert 'kiln_runs_active{job="none"} ' not in text

    def test_metrics_after_lifecycle(self, env):
        pid = create_pipeline(env)["pipeline"]["id"]
        trigger(env, pid)
        runner = register(env)
        job = claim(env, runner)[0]
        complete(env, runner, job, 0)
        claim(env, runner)
        text = env.client.get("/metrics", headers=auth(env.token)).text
        assert "kiln_jobs_claimed_total 2" in text
        assert 'kiln_jobs_completed_total{result="success"} 1' in text
        assert "kiln_jobs_running 1" in text

    def test_validation_error_shape(self, env):
        pid = create_pipeline(env)["pipeline"]["id"]
        r = env.client.post(f"/api/pipelines/{pid}/trigger", json={"branch": "main"}, headers=auth(env.token))
        assert r.status_code == 422
        body = r.json()
        assert body["error"] == "validation_error"
        assert any("commit_sha" in d["loc"] for d in body["detail"])


class TestSecurityUnit:
    def test_scopes_required_default_deny(self):
        p = security.Principal(name="x", key_id="k", scopes=frozenset({"read"}))
        assert p.has("read") and not p.has("trigger")
        admin = security.Principal(name="a", key_id="k", scopes=frozenset({"admin"}))
        assert admin.has("anything")

    def test_canonical_json_stable(self):
        assert security.canonical_json({"b": 1, "a": [1, 2]}) == '{"a":[1,2],"b":1}'

    def test_verify_chain_on_empty_db(self, tmp_path):
        box = build_store(tmp_path)
        v = security.verify_audit_chain(box.db)
        assert v == {"ok": True, "checked": 0, "head": "genesis"}
        box.db.close()

    def test_audit_round_trip_json_detail(self, env):
        with env.db.write() as conn:
            security.audit(conn, 1700000000.1234567, "tester", "x.y", "t1", {"k": "中文", "n": 1})
        rows = security.list_audit(env.db)
        assert rows[0]["detail"] == {"k": "中文", "n": 1}
        assert security.verify_audit_chain(env.db)["ok"] is True
        assert json.dumps(rows[0]["detail"], ensure_ascii=False)
