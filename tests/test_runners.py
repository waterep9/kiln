"""执行器注册/鉴权、心跳与租约、领取、围栏上报与日志（HTTP 层）。"""

from __future__ import annotations

import pytest

from helpers import (
    auth, claim, complete, create_key, create_pipeline, job_by_name, register,
    rhead, send_log, trigger,
)


def one_job_env(env, jobs=None, retries=0, lease_sec=10.0, capacity=1, labels=None):
    jobs = jobs or [{"name": "build", "commands": ["echo build"], "retries": retries}]
    data = create_pipeline(env, jobs=jobs)
    pid = data["pipeline"]["id"]
    run = trigger(env, pid).json()
    runner = register(env, labels=labels or [], capacity=capacity, lease_sec=lease_sec)
    return pid, run, runner


class TestRegistration:
    def test_register_returns_token_once(self, env):
        r = register(env, name="linux-1", labels=["linux", "linux", "gpu"], capacity=2, lease_sec=20)
        assert r["name"] == "linux-1"
        assert r["labels"] == ["linux", "gpu"]
        assert r["capacity"] == 2 and r["lease_sec"] == 20.0
        assert r["runner_token"].startswith("rk_")
        row = env.db.one("SELECT * FROM runners WHERE id=?", (r["runner_id"],))
        assert row["token_digest"] != r["runner_token"]
        assert row["token_prefix"] == r["runner_token"][3:].split(".", 1)[0]
        listed = env.client.get("/api/runners", headers=auth(env.token)).json()["items"]
        assert "runner_token" not in str(listed) and "token_digest" not in str(listed)
        assert "runner_token" not in str(rhead(r))
        audit = env.db.query("SELECT * FROM audit WHERE action='runner.registered'")
        assert len(audit) == 1
        assert r["runner_token"] not in audit[0]["detail_json"]

    def test_new_runner_offline_until_heartbeat(self, env):
        r = register(env)
        listed = env.client.get("/api/runners", headers=auth(env.token)).json()["items"][0]
        assert listed["status"] == "offline"
        assert listed["running_jobs"] == 0 and listed["free_slots"] == listed["capacity"]
        hb = env.client.post(f"/api/runners/{r['runner_id']}/heartbeat", json={}, headers=rhead(r))
        assert hb.status_code == 200
        assert hb.json()["status"] == "online"
        listed = env.client.get("/api/runners", headers=auth(env.token)).json()["items"][0]
        assert listed["status"] == "online"

    def test_duplicate_name_conflict(self, env):
        register(env, name="dup")
        r = env.client.post("/api/runners", json={"name": "dup", "labels": [], "capacity": 1, "lease_sec": 10},
                            headers=auth(env.token))
        assert r.status_code == 409

    @pytest.mark.parametrize("payload", [
        {"name": "Bad Name"},
        {"name": "ok", "labels": ["Bad Label"]},
        {"name": "ok", "labels": "linux"},
        {"name": "ok", "capacity": 0},
        {"name": "ok", "capacity": 17},
        {"name": "ok", "capacity": True},
        {"name": "ok", "lease_sec": 0.5},
        {"name": "ok", "lease_sec": 121},
        {"name": "ok", "lease_sec": True},
    ])
    def test_invalid_registration_422(self, env, payload):
        body = {"labels": [], "capacity": 1, "lease_sec": 10, **payload}
        r = env.client.post("/api/runners", json=body, headers=auth(env.token))
        assert r.status_code == 422, (payload, r.text)

    def test_register_requires_runners_write(self, env):
        token = create_key(env, "ro", ["read"])
        r = env.client.post("/api/runners", json={"name": "r", "labels": [], "capacity": 1, "lease_sec": 10},
                            headers=auth(token))
        assert r.status_code == 403


class TestRunnerAuth:
    def test_missing_or_bad_token(self, env):
        r = register(env)
        url = f"/api/runners/{r['runner_id']}/heartbeat"
        assert env.client.post(url, json={}).status_code == 401
        assert env.client.post(url, json={}, headers={"X-Runner-Token": "garbage"}).status_code == 401
        assert env.client.post(url, json={}, headers={"X-Runner-Token": "rk_deadbeef.nope"}).status_code == 401
        assert env.client.post(url, json={}, headers=auth(env.token)).status_code == 401  # Bearer 不算

    def test_other_runners_token_forbidden(self, env):
        a = register(env, name="a")
        b = register(env, name="b")
        r = env.client.post(f"/api/runners/{b['runner_id']}/heartbeat", json={}, headers=rhead(a))
        assert r.status_code == 403

    def test_claim_and_complete_need_token(self, env):
        _, _, runner = one_job_env(env)
        rid = runner["runner_id"]
        assert env.client.post(f"/api/runners/{rid}/claim", json={}).status_code == 401
        assert env.client.post(f"/api/runners/{rid}/jobs/job_x/complete", json={
            "fence": 1, "lease_token": "x", "exit_code": 0,
        }).status_code == 401

    def test_heartbeat_unknown_runner_forbidden(self, env):
        a = register(env, name="a")
        r = env.client.post("/api/runners/rnr_missing/heartbeat", json={}, headers=rhead(a))
        assert r.status_code == 403


class TestHeartbeat:
    def test_heartbeat_reports_fields(self, env):
        r = register(env, lease_sec=15)
        rv = env.client.post(f"/api/runners/{r['runner_id']}/heartbeat", json={}, headers=rhead(r)).json()
        assert rv["running_jobs"] == 0 and rv["lease_sec"] == 15.0
        assert rv["lease_until"] == env.clock.now() + 15.0
        listed = env.client.get("/api/runners", headers=auth(env.token)).json()["items"][0]
        assert listed["last_heartbeat"] == env.clock.now()

    def test_runner_offline_after_lease_passes(self, env):
        r = register(env, lease_sec=10)
        env.client.post(f"/api/runners/{r['runner_id']}/heartbeat", json={}, headers=rhead(r))
        env.clock.advance(9.9)
        assert env.client.get("/api/runners", headers=auth(env.token)).json()["items"][0]["status"] == "online"
        env.clock.advance(0.2)
        assert env.client.get("/api/runners", headers=auth(env.token)).json()["items"][0]["status"] == "offline"

    def test_heartbeat_extends_running_job_leases(self, env):
        _, run, runner = one_job_env(env, lease_sec=10.0)
        claim(env, runner)
        env.clock.advance(8)
        hb = env.client.post(f"/api/runners/{runner['runner_id']}/heartbeat", json={}, headers=rhead(runner)).json()
        assert hb["running_jobs"] == 1
        env.clock.advance(5)  # 距 claim 已 13s > 10s，但心跳把租约延到 8+10=18
        assert env.store.sweep()["requeued"] == 0
        env.clock.advance(6)  # 现在 19s > 18s；无重试的作业直接判失败
        assert env.store.sweep()["failed"] == 1

    def test_heartbeat_with_no_jobs(self, env):
        r = register(env)
        env.clock.advance(100)
        rv = env.client.post(f"/api/runners/{r['runner_id']}/heartbeat", json={}, headers=rhead(r)).json()
        assert rv["running_jobs"] == 0
        listed = env.client.get("/api/runners", headers=auth(env.token)).json()["items"][0]
        assert listed["status"] == "online"


class TestClaimApi:
    def test_claim_updates_runner_heartbeat_and_counts(self, env):
        _, _, runner = one_job_env(env, capacity=2)
        jobs = claim(env, runner)
        assert len(jobs) == 1
        listed = env.client.get("/api/runners", headers=auth(env.token)).json()["items"][0]
        assert listed["running_jobs"] == 1 and listed["free_slots"] == 1 and listed["status"] == "online"

    def test_claim_max_jobs(self, env):
        jobs = [{"name": "a", "commands": ["x"]}, {"name": "b", "commands": ["x"]}]
        _, _, runner = one_job_env(env, jobs=jobs, capacity=4)
        got = claim(env, runner, max_jobs=1)
        assert len(got) == 1 and got[0]["name"] == "a"

    def test_claim_invalid_max_jobs_422(self, env):
        _, _, runner = one_job_env(env)
        r = env.client.post(f"/api/runners/{runner['runner_id']}/claim", json={"max_jobs": 0},
                            headers=rhead(runner))
        assert r.status_code == 422

    def test_claim_wrong_labels_returns_empty(self, env):
        _, _, runner = one_job_env(env, jobs=[{"name": "gpu", "required_labels": ["gpu"], "commands": ["x"]}],
                                   labels=["linux"])
        assert claim(env, runner) == []


class TestLeaseExpiry:
    def test_expiry_requeues_with_backoff(self, env):
        _, run, runner = one_job_env(env, retries=1, lease_sec=10.0)
        first = claim(env, runner)[0]
        env.clock.advance(9.0)
        assert env.store.sweep()["requeued"] == 0
        env.clock.advance(1.01)
        swept = env.store.sweep()
        assert swept["requeued"] == 1 and swept["failed"] == 0
        assert swept["runs"] == [run["id"]]
        detail = env.client.get(f"/api/runs/{run['id']}", headers=auth(env.token)).json()
        build = job_by_name(detail, "build")
        assert build["status"] == "queued" and build["attempt"] == 1
        assert build["note"] == "lease_expired"
        assert build["fence"] == first["fence"] + 1
        assert detail["status"] == "running"
        assert env.app.state.metrics.counter("kiln_lease_expired_total", {"action": "requeued"}) == 1
        # 退避期内领不到
        assert claim(env, runner) == []
        env.clock.advance(0.25)
        second = claim(env, runner)[0]
        assert second["attempt"] == 2 and second["fence"] > first["fence"]
        # 旧租约彻底作废
        res = complete(env, runner, first, expect=409)
        assert res["error"] == "lease_lost"

    def test_expiry_final_attempt_fails_and_cascades(self, env):
        data = create_pipeline(env, jobs=[
            {"name": "build", "commands": ["x"]},
            {"name": "test", "needs": ["build"], "commands": ["y"]},
        ])
        run = trigger(env, data["pipeline"]["id"]).json()
        runner = register(env, lease_sec=5.0)
        claim(env, runner)
        env.clock.advance(5.01)
        swept = env.store.sweep()
        assert swept["failed"] == 1
        detail = env.client.get(f"/api/runs/{run['id']}", headers=auth(env.token)).json()
        build = job_by_name(detail, "build")
        assert build["status"] == "failed" and build["exit_code"] is None
        assert build["note"] == "lease_expired"
        assert job_by_name(detail, "test")["status"] == "cancelled"
        assert detail["status"] == "failed"
        assert env.app.state.metrics.counter("kiln_lease_expired_total", {"action": "failed"}) == 1

    def test_boundary_lease_until_equal_now_not_expired(self, env):
        _, _, runner = one_job_env(env, lease_sec=10.0)
        claim(env, runner)
        env.clock.advance(10.0)
        assert env.store.sweep()["requeued"] == 0
        env.clock.advance(0.001)
        assert env.store.sweep()["failed"] == 1

    def test_sweep_empty(self, env):
        assert env.store.sweep() == {"requeued": 0, "failed": 0, "runs": [], "checked_at": env.clock.now()}

    def test_sweep_explicit_now(self, env):
        _, _, runner = one_job_env(env, lease_sec=10.0)
        claim(env, runner)
        assert env.store.sweep(now=env.clock.now() + 11.0)["failed"] == 1

    def test_staged_cache_discarded_on_expiry(self, env):
        import base64
        jobs = [{"name": "build", "commands": ["x"], "caches": ["npm"], "retries": 1}]
        _, _, runner = one_job_env(env, jobs=jobs, lease_sec=10.0)
        first = claim(env, runner)[0]
        r = env.client.post(
            f"/api/runners/{runner['runner_id']}/jobs/{first['job_id']}/cache/npm/save",
            json={"fence": first["fence"], "lease_token": first["lease_token"],
                  "data_b64": base64.b64encode(b"cached").decode()},
            headers=rhead(runner),
        )
        assert r.status_code == 200
        env.clock.advance(10.5)
        env.store.sweep()
        env.clock.advance(0.3)
        second = claim(env, runner)[0]
        restored = env.client.post(
            f"/api/runners/{runner['runner_id']}/jobs/{second['job_id']}/cache/npm/restore",
            json={"fence": second["fence"], "lease_token": second["lease_token"]}, headers=rhead(runner),
        ).json()
        assert restored["hit"] is False
        assert env.db.scalar("SELECT COUNT(*) FROM cache_pointers") == 0


class TestCompleteApi:
    def _claimed(self, env, **kw):
        pid, run, runner = one_job_env(env, **kw)
        job = claim(env, runner)[0]
        return pid, run, runner, job

    def test_success_returns_run_detail(self, env):
        _, run, runner, job = self._claimed(env)
        resp = complete(env, runner, job, 0, tests={"total": 3, "passed": 3, "failed": 0, "skipped": 0})
        assert resp["status"] == "success"
        assert job_by_name(resp, "build")["tests"]["passed"] == 3
        assert env.app.state.metrics.counter("kiln_jobs_completed_total", {"result": "success"}) == 1

    def test_failure_records_exit_code_and_note(self, env):
        _, run, runner, job = self._claimed(env, retries=1)
        resp = complete(env, runner, job, 7, note="tests failed")
        build = job_by_name(resp, "build")
        assert build["status"] == "queued" and build["exit_code"] == 7
        assert build["note"] == "tests failed"

    def test_stale_fence_409(self, env):
        _, _, runner, job = self._claimed(env)
        resp = complete(env, runner, job, expect=409, fence=job["fence"] + 1)
        assert resp["error"] == "lease_lost"
        assert resp["detail"]["reason"] == "fence_mismatch"

    def test_stale_token_409(self, env):
        _, _, runner, job = self._claimed(env)
        resp = complete(env, runner, job, expect=409, lease_token="nope")
        assert resp["detail"]["reason"] == "token_mismatch"

    def test_double_complete_409(self, env):
        _, _, runner, job = self._claimed(env)
        complete(env, runner, job)
        resp = complete(env, runner, job, expect=409)
        assert resp["error"] == "lease_lost"

    def test_other_runner_complete_409(self, env):
        _, _, runner, job = self._claimed(env)
        other = register(env, name="other")
        payload = {"fence": job["fence"], "lease_token": job["lease_token"], "exit_code": 0}
        r = env.client.post(f"/api/runners/{other['runner_id']}/jobs/{job['job_id']}/complete",
                            json=payload, headers=rhead(other))
        assert r.status_code == 409 and r.json()["detail"]["reason"] == "runner_mismatch"

    def test_complete_missing_job_409(self, env):
        _, _, runner, _ = self._claimed(env)
        payload = {"fence": 1, "lease_token": "x", "exit_code": 0}
        r = env.client.post(f"/api/runners/{runner['runner_id']}/jobs/job_nope/complete",
                            json=payload, headers=rhead(runner))
        assert r.status_code == 409 and r.json()["detail"]["reason"] == "job_not_found"

    @pytest.mark.parametrize("payload", [
        {"exit_code": 300}, {"exit_code": -2}, {"exit_code": "0"}, {"exit_code": True},
        {"exit_code": 0, "tests": {"total": 1, "passed": 2}},
        {"exit_code": 0, "tests": {"bogus": 1}},
        {"exit_code": 0, "note": "x" * 201},
    ])
    def test_complete_validation_422(self, env, payload):
        _, _, runner, job = self._claimed(env)
        body = {"fence": job["fence"], "lease_token": job["lease_token"], **payload}
        r = env.client.post(f"/api/runners/{runner['runner_id']}/jobs/{job['job_id']}/complete",
                            json=body, headers=rhead(runner))
        assert r.status_code == 422, (payload, r.text)

    def test_lease_lost_after_run_cancel(self, env):
        _, run, runner, job = self._claimed(env)
        r = env.client.post(f"/api/runs/{run['id']}/cancel", json={"reason": "stop"}, headers=auth(env.token))
        assert r.status_code == 200
        resp = complete(env, runner, job, expect=409)
        assert resp["error"] == "lease_lost"


class TestLogsApi:
    def test_log_roundtrip(self, env):
        data = create_pipeline(env)
        run = trigger(env, data["pipeline"]["id"]).json()
        runner = register(env)
        job = claim(env, runner)[0]
        assert send_log(env, runner, job, 1, "line-1\n")["expected_next"] == 2
        send_log(env, runner, job, 2, "line-2\n")
        r = env.client.get(f"/api/runs/{run['id']}/jobs/{job['job_id']}/logs", headers=auth(env.token))
        assert r.status_code == 200
        body = r.json()
        assert [l["text"] for l in body["lines"]] == ["line-1\n", "line-2\n"]
        assert body["attempt"] == 1 and body["attempts"] == [1]

    def test_log_out_of_order_409(self, env):
        data = create_pipeline(env)
        trigger(env, data["pipeline"]["id"])
        runner = register(env)
        job = claim(env, runner)[0]
        resp = send_log(env, runner, job, 3, "jump", expect=409)
        assert resp["detail"] == {"expected_seq": 1, "got": 3}
        send_log(env, runner, job, 1, "ok")
        resp = send_log(env, runner, job, 1, "dup", expect=409)
        assert resp["detail"]["expected_seq"] == 2

    def test_log_wrong_lease_409(self, env):
        data = create_pipeline(env)
        trigger(env, data["pipeline"]["id"])
        runner = register(env)
        job = claim(env, runner)[0]
        resp = send_log(env, runner, job, 1, "x", fence=job["fence"] + 1, expect=409)
        assert resp["error"] == "lease_lost"

    def test_log_empty_text_422_and_too_long_413(self, env):
        data = create_pipeline(env)
        trigger(env, data["pipeline"]["id"])
        runner = register(env)
        job = claim(env, runner)[0]
        send_log(env, runner, job, 1, "", expect=422)
        send_log(env, runner, job, 1, "x" * 65537, expect=413)

    def test_logs_query_params(self, env):
        data = create_pipeline(env)
        run = trigger(env, data["pipeline"]["id"]).json()
        runner = register(env)
        job = claim(env, runner)[0]
        for i in range(1, 5):
            send_log(env, runner, job, i, f"l{i}\n")
        r = env.client.get(f"/api/runs/{run['id']}/jobs/{job['job_id']}/logs",
                           params={"after": 2, "limit": 1}, headers=auth(env.token)).json()
        assert [l["seq"] for l in r["lines"]] == [3] and r["has_more"] is True and r["next_after"] == 3

    def test_logs_unknown_run_or_job_404(self, env):
        assert env.client.get("/api/runs/run_x/jobs/job_y/logs", headers=auth(env.token)).status_code == 404
        data = create_pipeline(env)
        run = trigger(env, data["pipeline"]["id"]).json()
        assert env.client.get(f"/api/runs/{run['id']}/jobs/job_missing/logs",
                              headers=auth(env.token)).status_code == 404

    def test_logs_after_cancel_409(self, env):
        data = create_pipeline(env)
        run = trigger(env, data["pipeline"]["id"]).json()
        runner = register(env)
        job = claim(env, runner)[0]
        env.client.post(f"/api/runs/{run['id']}/cancel", json={}, headers=auth(env.token))
        send_log(env, runner, job, 1, "late", expect=409)
