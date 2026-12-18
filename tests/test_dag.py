"""DAG 推进、租约、重试、审批门、取消、并发组与日志（Store 层）。"""

from __future__ import annotations

import pytest

from kiln.errors import Conflict, Invalid, LeaseLost, NotFound, PayloadTooLarge

SIMPLE = [
    {"name": "build", "commands": ["echo build"]},
    {"name": "test", "needs": ["build"], "commands": ["echo test"]},
]

FORK = [
    {"name": "build", "commands": ["echo build"], "retries": 1},
    {"name": "test", "needs": ["build"], "commands": ["echo test"]},
    {"name": "package", "needs": ["test"], "commands": ["echo package"]},
    {"name": "lint", "commands": ["echo lint"]},
]

APPROVAL = [
    {"name": "build", "commands": ["echo build"]},
    {"name": "test", "needs": ["build"], "commands": ["echo test"]},
    {"name": "deploy", "needs": ["test"], "approval": True},
]

PATHS = [
    {"name": "docs", "paths": ["docs/**", "*.md"], "commands": ["echo docs"]},
    {"name": "build", "commands": ["echo build"]},
    {"name": "release", "needs": ["docs", "build"], "commands": ["echo release"]},
]


def make_pipe(box, jobs=None, name="web", concurrency=None, default_branch="main", project="acme"):
    payload = {
        "project": project, "name": name, "spec": {"jobs": jobs if jobs is not None else SIMPLE},
        "default_branch": default_branch,
    }
    if concurrency is not None:
        payload["concurrency"] = concurrency
    return box.store.create_pipeline("bot", payload)["pipeline"]["id"]


def make_runner(box, name="r1", labels=(), capacity=1, lease_sec=30.0):
    return box.store.register_runner("bot", {
        "name": name, "labels": list(labels), "capacity": capacity, "lease_sec": lease_sec,
    })


def trig(box, pid, commit="abcdef1234567", branch="main", changed_paths=None, priority=0, version_no=None):
    payload = {"commit_sha": commit, "branch": branch, "priority": priority}
    if changed_paths is not None:
        payload["changed_paths"] = changed_paths
    if version_no is not None:
        payload["version_no"] = version_no
    detail, replayed = box.store.trigger("bot", pid, payload)
    assert replayed is False
    return detail


def job_of(run, name):
    return next(j for j in run["jobs"] if j["name"] == name)


def claim_one(box, runner, expected=None):
    jobs = box.store.runner_claim(runner["runner_id"])
    if expected is not None:
        assert jobs, f"期望领到 {expected}，实际为空"
        assert jobs[0]["name"] == expected, [j["name"] for j in jobs]
    return jobs[0] if jobs else None


def ok(box, runner, job, tests=None):
    return box.store.complete_job(runner["runner_id"], job["job_id"], job["fence"], job["lease_token"], 0, tests)


def fail(box, runner, job, code=1):
    return box.store.complete_job(runner["runner_id"], job["job_id"], job["fence"], job["lease_token"], code)


# ---------------------------------------------------------------------------
# 触发与初始状态
# ---------------------------------------------------------------------------


class TestTrigger:
    def test_initial_statuses(self, box):
        pid = make_pipe(box)
        run = trig(box, pid)
        assert run["status"] == "queued"
        assert run["version_no"] == 1
        assert [(j["name"], j["status"]) for j in run["jobs"]] == [("build", "queued"), ("test", "blocked")]
        assert run["jobs_total"] == 2 and run["jobs_done"] == 0
        assert run["started_at"] is None and run["finished_at"] is None
        assert run["commit_sha"] == "abcdef1234567"
        assert box.metrics.counter("kiln_runs_triggered_total") == 1

    def test_trigger_audit(self, box):
        pid = make_pipe(box)
        run = trig(box, pid)
        rows = box.db.query("SELECT * FROM audit WHERE action='run.triggered'")
        assert len(rows) == 1
        assert rows[0]["target"] == run["id"]
        assert box.metrics.counter("kiln_runs_triggered_total") == 1

    def test_changed_paths_deduped(self, box):
        pid = make_pipe(box)
        run = trig(box, pid, changed_paths=["src/a.py", "src/a.py", "docs/x.md"])
        assert run["changed_paths"] == ["src/a.py", "docs/x.md"]

    @pytest.mark.parametrize("commit", ["ABCDEF123", "abc12", "zzzzzz1", "abcdef1" + "g", 123, ""])
    def test_bad_commit_sha(self, box, commit):
        pid = make_pipe(box)
        with pytest.raises(Invalid):
            trig(box, pid, commit=commit)

    @pytest.mark.parametrize("branch", ["", "bad branch", "a" * 70, "feat?x", 5])
    def test_bad_branch(self, box, branch):
        pid = make_pipe(box)
        with pytest.raises(Invalid):
            trig(box, pid, branch=branch)

    @pytest.mark.parametrize("paths", [["/etc/passwd"], ["src/../x"], ["a\\b"], [""], "src/a.py", [1], ["x" * 300]])
    def test_bad_changed_paths(self, box, paths):
        pid = make_pipe(box)
        with pytest.raises(Invalid):
            trig(box, pid, changed_paths=paths)

    @pytest.mark.parametrize("priority", [-1, 10, True, "1", 1.5])
    def test_bad_priority(self, box, priority):
        pid = make_pipe(box)
        with pytest.raises(Invalid):
            trig(box, pid, priority=priority)

    def test_unknown_pipeline(self, box):
        with pytest.raises(NotFound):
            trig(box, "plt_missing")


class TestPathsFilter:
    def test_docs_skipped_when_source_changed(self, box):
        pid = make_pipe(box, jobs=PATHS)
        run = trig(box, pid, changed_paths=["src/app.py"])
        docs = job_of(run, "docs")
        assert docs["status"] == "skipped" and docs["note"] == "paths_filtered"
        assert job_of(run, "build")["status"] == "queued"
        assert job_of(run, "release")["status"] == "blocked"
        assert run["jobs_done"] == 1

    def test_docs_runs_when_markdown_changed(self, box):
        pid = make_pipe(box, jobs=PATHS)
        run = trig(box, pid, changed_paths=["README.md"])
        assert job_of(run, "docs")["status"] == "queued"

    def test_no_changed_paths_runs_everything(self, box):
        pid = make_pipe(box, jobs=PATHS)
        run = trig(box, pid)
        assert job_of(run, "docs")["status"] == "queued"

    def test_skipped_dependency_satisfies_dependent(self, box):
        pid = make_pipe(box, jobs=PATHS)
        r = make_runner(box)
        trig(box, pid, changed_paths=["src/app.py"])
        job = claim_one(box, r, "build")
        after = ok(box, r, job)
        assert job_of(after, "docs")["status"] == "skipped"
        assert job_of(after, "release")["status"] == "queued"
        job = claim_one(box, r, "release")
        done = ok(box, r, job)
        assert done["status"] == "success"
        assert done["finished_at"] is not None

    def test_all_skipped_run_succeeds_immediately(self, box):
        pid = make_pipe(box, jobs=[{"name": "docs", "paths": ["docs/**"], "commands": ["echo docs"]}])
        run = trig(box, pid, changed_paths=["src/a.py"])
        assert run["status"] == "success"
        assert run["finished_at"] == box.clock.now()
        assert run["started_at"] is None
        assert box.metrics.counter("kiln_runs_finished_total", {"status": "success"}) == 1


# ---------------------------------------------------------------------------
# 领取（claim）
# ---------------------------------------------------------------------------


class TestClaim:
    def test_claim_only_queued(self, box):
        pid = make_pipe(box)
        trig(box, pid)
        r = make_runner(box, capacity=4)
        jobs = box.store.runner_claim(r["runner_id"])
        assert [j["name"] for j in jobs] == ["build"]

    def test_claim_moves_run_to_running(self, box):
        pid = make_pipe(box)
        run = trig(box, pid)
        r = make_runner(box)
        claim_one(box, r, "build")
        after = box.store.get_run(run["id"])
        assert after["status"] == "running"
        assert after["started_at"] == box.clock.now()
        assert job_of(after, "build")["status"] == "running"

    def test_label_filter(self, box):
        pid = make_pipe(box, jobs=[{"name": "gpu-job", "required_labels": ["linux", "gpu"], "commands": ["x"]}])
        trig(box, pid)
        cpu = make_runner(box, name="cpu", labels=["linux"])
        assert box.store.runner_claim(cpu["runner_id"]) == []
        mac = make_runner(box, name="mac", labels=["macos", "gpu"])
        assert box.store.runner_claim(mac["runner_id"]) == []
        gpu = make_runner(box, name="gpu", labels=["gpu", "linux", "extra"])
        jobs = box.store.runner_claim(gpu["runner_id"])
        assert [j["name"] for j in jobs] == ["gpu-job"]

    def test_capacity_limits_claims(self, box):
        pid = make_pipe(box, jobs=[
            {"name": "a", "commands": ["x"]}, {"name": "b", "commands": ["x"]}, {"name": "c", "commands": ["x"]},
        ])
        trig(box, pid)
        r1 = make_runner(box, name="one", capacity=1)
        assert len(box.store.runner_claim(r1["runner_id"])) == 1
        assert box.store.runner_claim(r1["runner_id"]) == []
        r2 = make_runner(box, name="two", capacity=2)
        assert len(box.store.runner_claim(r2["runner_id"])) == 2
        r3 = make_runner(box, name="three", capacity=2)
        assert box.store.runner_claim(r3["runner_id"]) == []

    def test_capacity_frees_after_completion(self, box):
        pid = make_pipe(box, jobs=[{"name": "a", "commands": ["x"]}, {"name": "b", "commands": ["x"]}])
        trig(box, pid)
        r = make_runner(box, capacity=1)
        first = claim_one(box, r)
        assert box.store.runner_claim(r["runner_id"]) == []
        ok(box, r, first)
        second = claim_one(box, r)
        assert second["job_id"] != first["job_id"]

    def test_max_jobs_limits(self, box):
        pid = make_pipe(box, jobs=[{"name": "a", "commands": ["x"]}, {"name": "b", "commands": ["x"]}])
        trig(box, pid)
        r = make_runner(box, capacity=4)
        assert len(box.store.runner_claim(r["runner_id"], max_jobs=1)) == 1

    def test_fifo_within_priority(self, box):
        pid = make_pipe(box)
        run1 = trig(box, pid)
        box.clock.advance(1)
        run2 = trig(box, pid, commit="1234567890a")
        r = make_runner(box, capacity=2)
        jobs = box.store.runner_claim(r["runner_id"])
        assert [j["run_id"] for j in jobs] == [run1["id"], run2["id"]]

    def test_priority_orders_runs(self, box):
        pid = make_pipe(box)
        low = trig(box, pid, priority=0)
        box.clock.advance(5)
        high = trig(box, pid, commit="1234567890a", priority=7)
        r = make_runner(box, capacity=2)
        jobs = box.store.runner_claim(r["runner_id"])
        assert jobs[0]["run_id"] == high["id"]
        assert jobs[1]["run_id"] == low["id"]

    def test_claim_payload_fields(self, box):
        pid = make_pipe(box, jobs=[{
            "name": "build", "commands": ["echo 1", "echo 2"], "timeout_sec": 42,
            "caches": ["npm"], "artifacts": ["dist"],
        }])
        run = trig(box, pid, commit="deadbeef001", branch="feat/x")
        r = make_runner(box, labels=["linux"], lease_sec=20)
        job = claim_one(box, r, "build")
        assert job["pipeline_id"] == pid and job["run_id"] == run["id"]
        assert job["commands"] == ["echo 1", "echo 2"]
        assert job["timeout_sec"] == 42 and job["lease_sec"] == 20.0
        assert job["caches"] == ["npm"] and job["artifacts"] == ["dist"]
        assert job["attempt"] == 1 and job["max_attempts"] == 1
        assert job["fence"] == 1
        assert job["env"]["KILN_COMMIT_SHA"] == "deadbeef001"
        assert job["env"]["KILN_BRANCH"] == "feat/x"
        assert job["env"]["KILN_JOB"] == "build"
        assert job["env"]["KILN_ATTEMPT"] == "1"
        assert job["env"]["KILN_RUN_ID"] == run["id"]

    def test_claim_unknown_runner(self, box):
        with pytest.raises(NotFound):
            box.store.runner_claim("rnr_missing")

    def test_claim_invalid_max_jobs(self, box):
        r = make_runner(box)
        with pytest.raises(Invalid):
            box.store.runner_claim(r["runner_id"], max_jobs=0)
        with pytest.raises(Invalid):
            box.store.runner_claim(r["runner_id"], max_jobs=True)


# ---------------------------------------------------------------------------
# 完成与失败级联
# ---------------------------------------------------------------------------


class TestComplete:
    def test_success_unblocks_next(self, box):
        pid = make_pipe(box, jobs=FORK)
        trig(box, pid)
        r = make_runner(box, capacity=1)
        build = claim_one(box, r, "build")
        after = ok(box, r, build, {"total": 10, "passed": 9, "failed": 0, "skipped": 1, "duration_ms": 120})
        assert job_of(after, "build")["status"] == "success"
        assert job_of(after, "build")["tests"] == {
            "total": 10, "passed": 9, "failed": 0, "skipped": 1, "duration_ms": 120,
        }
        assert job_of(after, "test")["status"] == "queued"
        assert job_of(after, "package")["status"] == "blocked"
        assert after["status"] == "running"
        assert after["jobs_done"] == 1

    def test_last_job_completes_run(self, box):
        pid = make_pipe(box)
        run = trig(box, pid)
        r = make_runner(box)
        ok(box, r, claim_one(box, r, "build"))
        done = ok(box, r, claim_one(box, r, "test"))
        assert done["status"] == "success"
        assert done["finished_at"] == box.clock.now()
        assert done["jobs_done"] == 2
        assert box.metrics.counter("kiln_runs_finished_total", {"status": "success"}) == 1
        assert box.db.query("SELECT * FROM audit WHERE action='run.finished' AND target=?", (run["id"],))

    def test_tests_defaults_filled(self, box):
        pid = make_pipe(box, jobs=[{"name": "build", "commands": ["x"]}])
        trig(box, pid)
        r = make_runner(box)
        job = claim_one(box, r, "build")
        done = ok(box, r, job, {"passed": 3, "failed": 1, "total": 5})
        assert job_of(done, "build")["tests"] == {
            "total": 5, "passed": 3, "failed": 1, "skipped": 0, "duration_ms": 0,
        }

    def test_failure_cascades_cancel_descendants(self, box):
        jobs = [
            {"name": "a", "commands": ["x"]},
            {"name": "b", "needs": ["a"], "commands": ["x"]},
            {"name": "c", "needs": ["b"], "commands": ["x"]},
            {"name": "d", "commands": ["x"]},
        ]
        pid = make_pipe(box, jobs=jobs)
        trig(box, pid)
        r = make_runner(box, capacity=1)
        a = claim_one(box, r, "a")
        after = fail(box, r, a, 3)
        assert job_of(after, "a")["status"] == "failed"
        assert job_of(after, "a")["exit_code"] == 3
        assert job_of(after, "b")["status"] == "cancelled"
        assert job_of(after, "b")["note"] == "upstream_failed"
        assert job_of(after, "c")["status"] == "cancelled"
        assert job_of(after, "d")["status"] == "queued"
        assert after["status"] == "running"  # d 还没跑完
        d = claim_one(box, r, "d")
        final = ok(box, r, d)
        assert final["status"] == "failed"
        assert final["finished_at"] == box.clock.now()

    def test_independent_sibling_success_does_not_rescue_failed_run(self, box):
        jobs = [
            {"name": "a", "commands": ["x"]},
            {"name": "b", "needs": ["a"], "commands": ["x"]},
            {"name": "d", "commands": ["x"]},
        ]
        pid = make_pipe(box, jobs=jobs)
        trig(box, pid)
        r = make_runner(box, capacity=2)
        pending = {j["name"]: j for j in box.store.runner_claim(r["runner_id"])}
        d_res = ok(box, r, pending["d"])
        assert d_res["status"] == "running"
        res = fail(box, r, pending["a"])
        assert job_of(res, "b")["status"] == "cancelled"
        assert res["status"] == "failed"

    def test_failure_retry_then_success(self, box):
        pid = make_pipe(box, jobs=[{"name": "build", "commands": ["x"], "retries": 1},
                                   {"name": "test", "needs": ["build"], "commands": ["y"]}])
        trig(box, pid)
        r = make_runner(box)
        first = claim_one(box, r, "build")
        after = fail(box, r, first, 2)
        build = job_of(after, "build")
        assert build["status"] == "queued"
        assert build["attempt"] == 1
        assert build["exit_code"] == 2
        assert after["status"] == "running"
        # 退避期内不可领取
        assert box.store.runner_claim(r["runner_id"]) == []
        box.clock.advance(0.99)
        assert box.store.runner_claim(r["runner_id"]) == []
        box.clock.advance(0.02)
        second = claim_one(box, r, "build")
        assert second["attempt"] == 2 and second["fence"] == first["fence"] + 2
        done = ok(box, r, second)
        assert job_of(done, "build")["status"] == "success"
        assert job_of(done, "test")["status"] == "queued"
        assert box.metrics.counter("kiln_job_retries_total") == 1

    def test_retry_backoff_exponential(self, box):
        pid = make_pipe(box, jobs=[{"name": "build", "commands": ["x"], "retries": 2}])
        trig(box, pid)
        r = make_runner(box)
        j1 = claim_one(box, r, "build")
        fail(box, r, j1)
        box.clock.advance(1.0)
        j2 = claim_one(box, r, "build")
        assert j2["attempt"] == 2
        fail(box, r, j2)
        # 第二次退避 = backoff * 2^(2-1) = 2s
        box.clock.advance(1.5)
        assert box.store.runner_claim(r["runner_id"]) == []
        box.clock.advance(0.5)
        j3 = claim_one(box, r, "build")
        assert j3["attempt"] == 3

    def test_retry_exhausted_fails_and_cancels(self, box):
        pid = make_pipe(box, jobs=FORK)
        trig(box, pid)
        r = make_runner(box, capacity=2)
        pending = {j["name"]: j for j in box.store.runner_claim(r["runner_id"])}
        res = ok(box, r, pending["lint"])
        assert res["status"] == "running"
        first = pending["build"]
        fail(box, r, first)
        box.clock.advance(1.0)
        pending = {j["name"]: j for j in box.store.runner_claim(r["runner_id"])}
        second = pending["build"]
        assert second["attempt"] == 2
        final = fail(box, r, second)
        assert job_of(final, "build")["status"] == "failed"
        assert job_of(final, "test")["status"] == "cancelled"
        assert job_of(final, "package")["status"] == "cancelled"
        assert final["status"] == "failed"

    def test_complete_validation_errors(self, box):
        pid = make_pipe(box, jobs=[{"name": "build", "commands": ["x"]}])
        trig(box, pid)
        r = make_runner(box)
        job = claim_one(box, r, "build")
        rid = r["runner_id"]
        with pytest.raises(Invalid):
            box.store.complete_job(rid, job["job_id"], job["fence"], job["lease_token"], 300)
        with pytest.raises(Invalid):
            box.store.complete_job(rid, job["job_id"], job["fence"], job["lease_token"], True)
        with pytest.raises(Invalid):
            box.store.complete_job(rid, job["job_id"], job["fence"], job["lease_token"], "0")

    @pytest.mark.parametrize("tests", [
        {"unknown": 1},
        {"total": 5, "passed": 4, "failed": 2},
        {"total": 5, "skipped": 6},
        {"total": -1},
        {"total": True},
        {"passed": "3"},
        "not-a-dict",
        {"total": 10 ** 10},
    ])
    def test_complete_bad_tests(self, box, tests):
        pid = make_pipe(box, jobs=[{"name": "build", "commands": ["x"]}])
        trig(box, pid)
        r = make_runner(box)
        job = claim_one(box, r, "build")
        with pytest.raises(Invalid):
            box.store.complete_job(r["runner_id"], job["job_id"], job["fence"], job["lease_token"], 0, tests)

    def test_note_too_long(self, box):
        pid = make_pipe(box, jobs=[{"name": "build", "commands": ["x"]}])
        trig(box, pid)
        r = make_runner(box)
        job = claim_one(box, r, "build")
        with pytest.raises(Invalid):
            box.store.complete_job(r["runner_id"], job["job_id"], job["fence"], job["lease_token"], 1,
                                   note="x" * 201)


class TestLeaseFencing:
    def _setup(self, box):
        pid = make_pipe(box, jobs=[{"name": "build", "commands": ["x"]}])
        run = trig(box, pid)
        r = make_runner(box, name="r1")
        job = claim_one(box, r, "build")
        return run, r, job

    def test_wrong_fence_rejected(self, box):
        _, r, job = self._setup(box)
        with pytest.raises(LeaseLost) as ei:
            box.store.complete_job(r["runner_id"], job["job_id"], job["fence"] + 1, job["lease_token"], 0)
        assert ei.value.detail["reason"] == "fence_mismatch"

    def test_wrong_token_rejected(self, box):
        _, r, job = self._setup(box)
        with pytest.raises(LeaseLost) as ei:
            box.store.complete_job(r["runner_id"], job["job_id"], job["fence"], "wrong-token", 0)
        assert ei.value.detail["reason"] == "token_mismatch"

    def test_other_runner_rejected(self, box):
        _, r, job = self._setup(box)
        other = make_runner(box, name="r2")
        with pytest.raises(LeaseLost) as ei:
            box.store.complete_job(other["runner_id"], job["job_id"], job["fence"], job["lease_token"], 0)
        assert ei.value.detail["reason"] == "runner_mismatch"

    def test_missing_job_rejected(self, box):
        _, r, _ = self._setup(box)
        with pytest.raises(LeaseLost) as ei:
            box.store.complete_job(r["runner_id"], "job_missing", 1, "x", 0)
        assert ei.value.detail["reason"] == "job_not_found"

    def test_double_complete_rejected(self, box):
        _, r, job = self._setup(box)
        ok(box, r, job)
        with pytest.raises(LeaseLost) as ei:
            ok(box, r, job)
        assert ei.value.detail["reason"] == "job_success"
        assert box.metrics.counter("kiln_leases_lost_total", {"reason": "job_success"}) == 1

    def test_old_lease_after_retry_rejected(self, box):
        pid = make_pipe(box, jobs=[{"name": "build", "commands": ["x"], "retries": 1}])
        trig(box, pid)
        r = make_runner(box)
        first = claim_one(box, r, "build")
        fail(box, r, first)
        box.clock.advance(1.0)
        second = claim_one(box, r, "build")
        assert second["fence"] > first["fence"] and second["lease_token"] != first["lease_token"]
        with pytest.raises(LeaseLost):
            ok(box, r, first)
        ok(box, r, second)

    def test_get_run_hides_lease_token(self, box):
        run, _, _ = self._setup(box)
        detail = box.store.get_run(run["id"])
        assert "lease_token" not in detail["jobs"][0]
        assert "lease_token" not in str(detail)


class TestApproval:
    def test_deploy_waits_for_deps_then_approval(self, box):
        pid = make_pipe(box, jobs=APPROVAL)
        run = trig(box, pid)
        r = make_runner(box)
        ok(box, r, claim_one(box, r, "build"))
        ok(box, r, claim_one(box, r, "test"))
        mid = box.store.get_run(run["id"])
        assert job_of(mid, "deploy")["status"] == "awaiting_approval"
        assert mid["awaiting_approval"] == [job_of(mid, "deploy")["id"]]
        assert box.store.runner_claim(r["runner_id"]) == []  # 审批门不会被领取
        final = box.store.approve_job("boss", run["id"], job_of(mid, "deploy")["id"], "approve", "ok")
        assert job_of(final, "deploy")["status"] == "success"
        assert "approved by boss" in job_of(final, "deploy")["note"]
        assert final["status"] == "success"

    def test_root_approval_job_waits_immediately(self, box):
        pid = make_pipe(box, jobs=[{"name": "gate", "approval": True}, {"name": "after", "needs": ["gate"], "commands": ["x"]}])
        run = trig(box, pid)
        assert job_of(run, "gate")["status"] == "awaiting_approval"
        assert job_of(run, "after")["status"] == "blocked"
        assert run["status"] == "queued"

    def test_reject_fails_and_cancels_downstream(self, box):
        pid = make_pipe(box, jobs=APPROVAL)
        run = trig(box, pid)
        r = make_runner(box)
        ok(box, r, claim_one(box, r, "build"))
        ok(box, r, claim_one(box, r, "test"))
        mid = box.store.get_run(run["id"])
        final = box.store.approve_job("boss", run["id"], job_of(mid, "deploy")["id"], "reject", "回滚风险大")
        deploy = job_of(final, "deploy")
        assert deploy["status"] == "failed"
        assert "rejected by boss: 回滚风险大" in deploy["note"]
        assert final["status"] == "failed"
        assert box.metrics.counter("kiln_jobs_completed_total", {"result": "approval_rejected"}) == 1

    def test_reject_gate_cancels_dependent_jobs(self, box):
        jobs = [{"name": "gate", "approval": True}, {"name": "after", "needs": ["gate"], "commands": ["x"]}]
        pid = make_pipe(box, jobs=jobs)
        run = trig(box, pid)
        gate = job_of(run, "gate")
        final = box.store.approve_job("boss", run["id"], gate["id"], "reject")
        assert job_of(final, "after")["status"] == "cancelled"
        assert final["status"] == "failed"

    def test_invalid_decision(self, box):
        pid = make_pipe(box, jobs=[{"name": "gate", "approval": True}])
        run = trig(box, pid)
        gate = job_of(run, "gate")
        with pytest.raises(Invalid):
            box.store.approve_job("boss", run["id"], gate["id"], "maybe")

    def test_approve_not_awaiting(self, box):
        pid = make_pipe(box)
        run = trig(box, pid)
        with pytest.raises(Conflict):
            box.store.approve_job("boss", run["id"], job_of(run, "build")["id"], "approve")

    def test_approve_after_run_finished(self, box):
        pid = make_pipe(box, jobs=[{"name": "gate", "approval": True}])
        run = trig(box, pid)
        gate = job_of(run, "gate")
        box.store.approve_job("boss", run["id"], gate["id"], "approve")
        with pytest.raises(Conflict):
            box.store.approve_job("boss", run["id"], gate["id"], "approve")

    def test_approve_missing_job(self, box):
        pid = make_pipe(box, jobs=[{"name": "gate", "approval": True}])
        run = trig(box, pid)
        with pytest.raises(NotFound):
            box.store.approve_job("boss", run["id"], "job_missing", "approve")

    def test_note_too_long(self, box):
        pid = make_pipe(box, jobs=[{"name": "gate", "approval": True}])
        run = trig(box, pid)
        with pytest.raises(Invalid):
            box.store.approve_job("boss", run["id"], job_of(run, "gate")["id"], "approve", "x" * 201)


class TestCancel:
    def test_cancel_queued_run(self, box):
        pid = make_pipe(box)
        run = trig(box, pid)
        after = box.store.cancel_run("bot", run["id"], "不需要了")
        assert after["status"] == "cancelled"
        assert after["reason"] == "不需要了"
        assert after["finished_at"] == box.clock.now()
        assert [(j["name"], j["status"]) for j in after["jobs"]] == [("build", "cancelled"), ("test", "cancelled")]
        assert box.metrics.counter("kiln_runs_finished_total", {"status": "cancelled"}) == 1
        assert box.db.query("SELECT * FROM audit WHERE action='run.cancelled' AND target=?", (run["id"],))

    def test_cancel_running_run_fences_job(self, box):
        pid = make_pipe(box)
        run = trig(box, pid)
        r = make_runner(box)
        job = claim_one(box, r, "build")
        after = box.store.cancel_run("bot", run["id"])
        build = job_of(after, "build")
        assert after["status"] == "cancelled" and build["status"] == "cancelled"
        assert build["runner_id"] is None
        assert build["fence"] == job["fence"] + 1
        with pytest.raises(LeaseLost) as ei:
            ok(box, r, job)
        assert ei.value.detail["reason"] == "job_cancelled"

    def test_cancel_awaiting_approval(self, box):
        pid = make_pipe(box, jobs=[{"name": "gate", "approval": True}, {"name": "after", "needs": ["gate"], "commands": ["x"]}])
        run = trig(box, pid)
        after = box.store.cancel_run("bot", run["id"])
        assert [j["status"] for j in after["jobs"]] == ["cancelled", "cancelled"]

    def test_cancel_terminal_rejected(self, box):
        pid = make_pipe(box, jobs=[{"name": "gate", "approval": True}])
        run = trig(box, pid)
        box.store.approve_job("boss", run["id"], job_of(run, "gate")["id"], "approve")
        with pytest.raises(Conflict):
            box.store.cancel_run("bot", run["id"])

    def test_cancel_unknown(self, box):
        with pytest.raises(NotFound):
            box.store.cancel_run("bot", "run_missing")

    def test_cancelled_job_not_claimable(self, box):
        pid = make_pipe(box)
        run = trig(box, pid)
        box.store.cancel_run("bot", run["id"])
        r = make_runner(box)
        assert box.store.runner_claim(r["runner_id"]) == []

    def test_cancel_empty_reason_defaults(self, box):
        pid = make_pipe(box)
        run = trig(box, pid)
        after = box.store.cancel_run("bot", run["id"], "   ")
        assert after["reason"] == "user_cancelled"


class TestConcurrencyGroups:
    def test_group_none_allows_parallel(self, box):
        pid = make_pipe(box)
        a = trig(box, pid)
        b = trig(box, pid, commit="1234567890a")
        assert a["status"] == b["status"] == "queued"

    def test_group_pipeline_conflict(self, box):
        pid = make_pipe(box, concurrency={"group_by": "pipeline", "cancel_in_progress": False})
        first = trig(box, pid)
        with pytest.raises(Conflict) as ei:
            trig(box, pid, commit="1234567890a")
        assert ei.value.detail["active_runs"] == [first["id"]]
        # 另一个流水线不受影响
        other = make_pipe(box, name="other", concurrency={"group_by": "pipeline", "cancel_in_progress": False})
        trig(box, other)
        # 第一个运行结束后可以再触发
        box.store.cancel_run("bot", first["id"])
        assert trig(box, pid, commit="1234567890a")["status"] == "queued"

    def test_group_pipeline_supersede(self, box):
        pid = make_pipe(box, concurrency={"group_by": "pipeline", "cancel_in_progress": True})
        first = trig(box, pid)
        r = make_runner(box)
        job = claim_one(box, r, "build")
        second = trig(box, pid, commit="1234567890a")
        old = box.store.get_run(first["id"])
        assert old["status"] == "cancelled"
        assert old["reason"] == "superseded"
        assert old["superseded_by"] == second["id"]
        assert job_of(old, "build")["status"] == "cancelled"
        assert second["status"] == "queued"
        with pytest.raises(LeaseLost):
            ok(box, r, job)
        rows = box.db.query("SELECT * FROM audit WHERE action='run.superseded' AND target=?", (first["id"],))
        assert len(rows) == 1
        import json as _json
        assert _json.loads(rows[0]["detail_json"])["superseded_by"] == second["id"]

    def test_group_branch_independent(self, box):
        pid = make_pipe(box, concurrency={"group_by": "branch", "cancel_in_progress": False})
        main_run = trig(box, pid, branch="main")
        feat_run = trig(box, pid, branch="feat/x", commit="1234567890a")
        assert feat_run["status"] == "queued"
        with pytest.raises(Conflict):
            trig(box, pid, branch="main", commit="2234567890a")
        assert box.store.get_run(main_run["id"])["status"] == "queued"

    def test_group_branch_supersede_only_same_branch(self, box):
        pid = make_pipe(box, concurrency={"group_by": "branch", "cancel_in_progress": True})
        main_run = trig(box, pid, branch="main")
        f1 = trig(box, pid, branch="feat/x", commit="1234567890a")
        f2 = trig(box, pid, branch="feat/x", commit="2234567890a")
        assert box.store.get_run(f1["id"])["status"] == "cancelled"
        assert box.store.get_run(f2["id"])["status"] == "queued"
        assert box.store.get_run(main_run["id"])["status"] == "queued"

    def test_supersede_awaiting_approval_run(self, box):
        pid = make_pipe(box, jobs=[{"name": "gate", "approval": True}],
                        concurrency={"group_by": "pipeline", "cancel_in_progress": True})
        first = trig(box, pid)
        second = trig(box, pid, commit="1234567890a")
        assert box.store.get_run(first["id"])["status"] == "cancelled"
        assert job_of(second, "gate")["status"] == "awaiting_approval"


class TestRerun:
    def test_rerun_copies_params(self, box):
        pid = make_pipe(box, jobs=[{"name": "build", "commands": ["x"]}])
        orig = trig(box, pid, commit="abcdef1234567", branch="feat/x", priority=4,
                    changed_paths=["src/a.py"])
        r = make_runner(box)
        final = fail(box, r, claim_one(box, r, "build"), 1)
        assert final["status"] == "failed"
        new = box.store.rerun("bot", orig["id"])
        assert new["id"] != orig["id"]
        assert new["retry_of"] == orig["id"]
        assert new["commit_sha"] == orig["commit_sha"]
        assert new["branch"] == "feat/x"
        assert new["priority"] == 4
        assert new["changed_paths"] == ["src/a.py"]
        assert new["status"] == "queued"
        assert new["jobs"][0]["status"] == "queued"
        assert box.store.get_run(orig["id"])["status"] == "failed"

    def test_rerun_unknown(self, box):
        with pytest.raises(NotFound):
            box.store.rerun("bot", "run_missing")


class TestLogsStore:
    def _job(self, box, retries=1):
        pid = make_pipe(box, jobs=[{"name": "build", "commands": ["x"], "retries": retries}])
        run = trig(box, pid)
        r = make_runner(box)
        job = claim_one(box, r, "build")
        return run, r, job

    def test_append_and_fetch(self, box):
        run, r, job = self._job(box)
        rid = r["runner_id"]
        res1 = box.store.append_log(rid, job["job_id"], job["fence"], job["lease_token"], 1, "line1\n")
        assert res1["expected_next"] == 2 and res1["attempt"] == 1
        box.clock.advance(1)
        box.store.append_log(rid, job["job_id"], job["fence"], job["lease_token"], 2, "line2\n")
        logs = box.store.get_logs(run["id"], job["job_id"])
        assert logs["attempt"] == 1 and logs["attempts"] == [1]
        assert [l["text"] for l in logs["lines"]] == ["line1\n", "line2\n"]
        assert logs["next_after"] == 2 and logs["has_more"] is False
        page = box.store.get_logs(run["id"], job["job_id"], after=1, limit=1)
        assert [l["seq"] for l in page["lines"]] == [2]
        page = box.store.get_logs(run["id"], job["job_id"], limit=1)
        assert page["has_more"] is True and page["next_after"] == 1

    def test_seq_gap_and_duplicate_rejected(self, box):
        _, r, job = self._job(box)
        rid = r["runner_id"]
        with pytest.raises(Conflict) as ei:
            box.store.append_log(rid, job["job_id"], job["fence"], job["lease_token"], 2, "x")
        assert ei.value.detail["expected_seq"] == 1
        box.store.append_log(rid, job["job_id"], job["fence"], job["lease_token"], 1, "a")
        with pytest.raises(Conflict):
            box.store.append_log(rid, job["job_id"], job["fence"], job["lease_token"], 1, "b")
        with pytest.raises(Conflict):
            box.store.append_log(rid, job["job_id"], job["fence"], job["lease_token"], 3, "c")

    def test_logs_lease_validation(self, box):
        _, r, job = self._job(box)
        rid = r["runner_id"]
        with pytest.raises(LeaseLost):
            box.store.append_log(rid, job["job_id"], job["fence"], "bad", 1, "x")
        with pytest.raises(LeaseLost):
            box.store.append_log(rid, job["job_id"], job["fence"] + 1, job["lease_token"], 1, "x")

    def test_log_text_validation(self, box):
        _, r, job = self._job(box)
        rid = r["runner_id"]
        with pytest.raises(Invalid):
            box.store.append_log(rid, job["job_id"], job["fence"], job["lease_token"], 1, "")
        with pytest.raises(PayloadTooLarge):
            box.store.append_log(rid, job["job_id"], job["fence"], job["lease_token"], 1, "x" * 65537)
        with pytest.raises(Invalid):
            box.store.append_log(rid, job["job_id"], job["fence"], job["lease_token"], 0, "x")
        with pytest.raises(Invalid):
            box.store.append_log(rid, job["job_id"], job["fence"], job["lease_token"], True, "x")

    def test_logs_isolated_per_attempt(self, box):
        run, r, job = self._job(box, retries=1)
        rid = r["runner_id"]
        box.store.append_log(rid, job["job_id"], job["fence"], job["lease_token"], 1, "attempt1-a")
        box.store.append_log(rid, job["job_id"], job["fence"], job["lease_token"], 2, "attempt1-b")
        fail(box, r, job)
        box.clock.advance(1)
        second = claim_one(box, r, "build")
        assert second["attempt"] == 2
        box.store.append_log(rid, job["job_id"], second["fence"], second["lease_token"], 1, "attempt2-a")
        latest = box.store.get_logs(run["id"], job["job_id"])
        assert latest["attempt"] == 2 and latest["attempts"] == [1, 2]
        assert [l["text"] for l in latest["lines"]] == ["attempt2-a"]
        old = box.store.get_logs(run["id"], job["job_id"], attempt=1)
        assert [l["text"] for l in old["lines"]] == ["attempt1-a", "attempt1-b"]

    def test_logs_unstarted_job(self, box):
        pid = make_pipe(box)
        run = trig(box, pid)
        test_job = job_of(run, "test")
        logs = box.store.get_logs(run["id"], test_job["id"])
        assert logs["attempt"] == 0 and logs["lines"] == [] and logs["attempts"] == []

    def test_logs_unknown_job_or_wrong_run(self, box):
        pid = make_pipe(box)
        run = trig(box, pid)
        with pytest.raises(NotFound):
            box.store.get_logs(run["id"], "job_missing")
        other = trig(box, pid, commit="1234567890a")
        with pytest.raises(NotFound):
            box.store.get_logs(run["id"], job_of(other, "build")["id"])
        with pytest.raises(NotFound):
            box.store.get_logs("run_missing", job_of(run, "build")["id"])


class TestListRuns:
    def test_filters_and_pagination(self, box):
        p1 = make_pipe(box, name="web")
        p2 = make_pipe(box, name="api")
        r1 = trig(box, p1, branch="main", commit="aaaaaaaa111")
        box.clock.advance(1)
        r2 = trig(box, p1, branch="feat/x", commit="bbbbbbbb222")
        box.clock.advance(1)
        r3 = trig(box, p2, branch="main", commit="cccccccc333")
        box.store.cancel_run("bot", r2["id"])
        all_runs = box.store.list_runs()
        assert all_runs["total"] == 3
        assert [i["id"] for i in all_runs["items"]] == [r3["id"], r2["id"], r1["id"]]
        assert box.store.list_runs(pipeline_id=p1)["total"] == 2
        assert [i["id"] for i in box.store.list_runs(status="cancelled")["items"]] == [r2["id"]]
        assert box.store.list_runs(branch="main")["total"] == 2
        assert [i["id"] for i in box.store.list_runs(commit_sha="cccccccc333")["items"]] == [r3["id"]]
        page = box.store.list_runs(limit=1, offset=1)
        assert page["total"] == 3 and [i["id"] for i in page["items"]] == [r2["id"]]

    def test_invalid_status(self, box):
        with pytest.raises(Invalid):
            box.store.list_runs(status="weird")

    def test_limit_clamped(self, box):
        pid = make_pipe(box)
        trig(box, pid)
        res = box.store.list_runs(limit=10_000)
        assert res["limit"] == 200
