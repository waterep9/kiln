"""分支回退缓存、暂存-成功提升、LRU/配额淘汰、内容寻址产物与损坏检测。"""

from __future__ import annotations

import base64
import os

from conftest import build_store

from helpers import (
    auth, claim, complete, create_pipeline, register, restore_cache,
    rhead, save_cache, trigger, upload_artifact,
)


def _b64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def cache_env(env, commit="abcdef1234", branch="main", jobs=None, default_branch="main"):
    jobs = jobs or [{"name": "build", "commands": ["x"], "caches": ["npm"], "artifacts": ["dist"]}]
    pid = create_pipeline(env, jobs=jobs, default_branch=default_branch)["pipeline"]["id"]
    runner = register(env, lease_sec=30)
    run = trigger(env, pid, commit=commit, branch=branch).json()
    return pid, run, runner


class TestCacheBasics:
    def test_restore_miss_when_empty(self, env):
        pid, run, runner = cache_env(env)
        job = claim(env, runner)[0]
        res = restore_cache(env, runner, job, "npm")
        assert res["hit"] is False and res["branch"] == "main"
        assert env.app.state.metrics.counter("kiln_cache_restore_total", {"result": "miss"}) == 1

    def test_save_staged_not_visible_until_success(self, env):
        pid, run, runner = cache_env(env)
        job = claim(env, runner)[0]
        data = b"PK\x03\x04fake-zip-content-v1"
        staged = save_cache(env, runner, job, "npm", data)
        assert staged["staged"] is True and staged["size"] == len(data)
        view = env.client.get(f"/api/pipelines/{pid}/cache", headers=auth(env.token)).json()
        assert view["pointers"] == [] and view["entries"] == []
        assert restore_cache(env, runner, job, "npm")["hit"] is False
        complete(env, runner, job, 0)
        view = env.client.get(f"/api/pipelines/{pid}/cache", headers=auth(env.token)).json()
        assert len(view["pointers"]) == 1 and view["pointers"][0]["name"] == "npm"
        assert view["entries"][0]["sha256"] == staged["sha256"]

    def test_cache_hit_after_success(self, env):
        pid, run, runner = cache_env(env)
        job1 = claim(env, runner)[0]
        data = b"npm-cache-archive-001"
        save_cache(env, runner, job1, "npm", data)
        complete(env, runner, job1, 0)
        run2 = trigger(env, pid, commit="1234567890ab", branch="main").json()
        job2 = claim(env, runner)[0]
        assert job2["run_id"] == run2["id"]
        res = restore_cache(env, runner, job2, "npm")
        assert res["hit"] is True
        assert res["from_branch"] == "main" and res["fallback"] is False
        assert base64.b64decode(res["data_b64"]) == data
        assert res["size"] == len(data)
        view = env.client.get(f"/api/pipelines/{pid}/cache", headers=auth(env.token)).json()
        assert view["entries"][0]["hits"] == 1
        assert view["totals"]["bytes"] == len(data)

    def test_second_save_overwrites_staging(self, env):
        pid, run, runner = cache_env(env)
        job = claim(env, runner)[0]
        save_cache(env, runner, job, "npm", b"first")
        save_cache(env, runner, job, "npm", b"second")
        assert env.db.scalar("SELECT COUNT(*) FROM cache_staging WHERE job_id=?", (job["job_id"],)) == 1
        complete(env, runner, job, 0)
        trigger(env, pid, commit="1234567890ab", branch="main")
        job2 = claim(env, runner)[0]
        assert base64.b64decode(restore_cache(env, runner, job2, "npm")["data_b64"]) == b"second"

    def test_failed_job_discards_staging(self, env):
        pid, run, runner = cache_env(env, jobs=[
            {"name": "build", "commands": ["x"], "caches": ["npm"], "retries": 1},
        ])
        job = claim(env, runner)[0]
        save_cache(env, runner, job, "npm", b"should-not-persist")
        complete(env, runner, job, 1)
        assert env.db.scalar("SELECT COUNT(*) FROM cache_staging WHERE job_id=?", (job["job_id"],)) == 0
        env.clock.advance(1.0)
        job2 = claim(env, runner)[0]
        save_cache(env, runner, job2, "npm", b"good")
        res = complete(env, runner, job2, 0)
        assert res["status"] == "success"
        view = env.client.get(f"/api/pipelines/{pid}/cache", headers=auth(env.token)).json()
        assert len(view["entries"]) == 1 and view["entries"][0]["size"] == 4

    def test_cancelled_job_discards_staging(self, env):
        pid, run, runner = cache_env(env)
        job = claim(env, runner)[0]
        save_cache(env, runner, job, "npm", b"staged")
        env.client.post(f"/api/runs/{run['id']}/cancel", json={}, headers=auth(env.token))
        assert env.db.scalar("SELECT COUNT(*) FROM cache_staging") == 0
        assert env.db.scalar("SELECT COUNT(*) FROM cache_pointers") == 0

    def test_undeclared_cache_rejected(self, env):
        pid, run, runner = cache_env(env)
        job = claim(env, runner)[0]
        save_cache(env, runner, job, "pip", b"x", expect=422)
        restore_cache(env, runner, job, "pip", expect=422)
        assert env.db.scalar("SELECT COUNT(*) FROM cache_entries") == 0

    def test_job_without_cache_declaration(self, env):
        jobs = [
            {"name": "a", "commands": ["x"], "caches": ["npm"]},
            {"name": "b", "needs": ["a"], "commands": ["y"]},
        ]
        pid, run, runner = cache_env(env, jobs=jobs)
        job_a = claim(env, runner)[0]
        save_cache(env, runner, job_a, "npm", b"payload")
        complete(env, runner, job_a, 0)
        job_b = claim(env, runner)[0]
        assert job_b["name"] == "b"
        restore_cache(env, runner, job_b, "npm", expect=422)

    def test_invalid_base64_422(self, env):
        pid, run, runner = cache_env(env)
        job = claim(env, runner)[0]
        r = env.client.post(
            f"/api/runners/{runner['runner_id']}/jobs/{job['job_id']}/cache/npm/save",
            json={"fence": job["fence"], "lease_token": job["lease_token"], "data_b64": "!!!notbase64!!!"},
            headers=rhead(runner),
        )
        assert r.status_code == 422

    def test_cache_too_large_413(self, env):
        pid, run, runner = cache_env(env)
        job = claim(env, runner)[0]
        big = b"x" * (64 * 1024 + 1)
        save_cache(env, runner, job, "npm", big, expect=413)
        assert env.db.scalar("SELECT COUNT(*) FROM cache_staging") == 0

    def test_cache_wrong_lease_409(self, env):
        pid, run, runner = cache_env(env)
        job = claim(env, runner)[0]
        save_cache(env, runner, job, "npm", b"x", fence=99, expect=409)
        restore_cache(env, runner, job, "npm", lease_token="nope", expect=409)

    def test_save_after_complete_409(self, env):
        pid, run, runner = cache_env(env)
        job = claim(env, runner)[0]
        complete(env, runner, job, 0)
        save_cache(env, runner, job, "npm", b"late", expect=409)
        restore_cache(env, runner, job, "npm", expect=409)


class TestCacheFallback:
    def _seed_main(self, env, data=b"main-cache"):
        pid, run, runner = cache_env(env)
        job = claim(env, runner)[0]
        save_cache(env, runner, job, "npm", data)
        complete(env, runner, job, 0)
        return pid, runner

    def test_feature_branch_falls_back_to_default(self, env):
        pid, runner = self._seed_main(env)
        trigger(env, pid, commit="1111111111aa", branch="feat/login")
        job = claim(env, runner)[0]
        res = restore_cache(env, runner, job, "npm")
        assert res["hit"] is True
        assert res["branch"] == "feat/login"
        assert res["from_branch"] == "main"
        assert res["fallback"] is True
        assert base64.b64decode(res["data_b64"]) == b"main-cache"
        assert env.app.state.metrics.counter("kiln_cache_restore_total", {"result": "fallback"}) == 1

    def test_feature_branch_own_cache_shadows_main(self, env):
        pid, runner = self._seed_main(env)
        trigger(env, pid, commit="1111111111aa", branch="feat/login")
        job = claim(env, runner)[0]
        save_cache(env, runner, job, "npm", b"feature-cache")
        complete(env, runner, job, 0)
        # 同分支再次运行命中自己的缓存
        trigger(env, pid, commit="2222222222bb", branch="feat/login")
        job = claim(env, runner)[0]
        res = restore_cache(env, runner, job, "npm")
        assert res["from_branch"] == "feat/login" and res["fallback"] is False
        assert base64.b64decode(res["data_b64"]) == b"feature-cache"
        complete(env, runner, job, 0)
        # 其他分支仍回退 main
        trigger(env, pid, commit="3333333333cc", branch="feat/other")
        job = claim(env, runner)[0]
        res = restore_cache(env, runner, job, "npm")
        assert base64.b64decode(res["data_b64"]) == b"main-cache"

    def test_custom_default_branch(self, env):
        pid, run, runner = cache_env(env, branch="develop", default_branch="develop",
                                     commit="aaaaaaa1111")
        job = claim(env, runner)[0]
        save_cache(env, runner, job, "npm", b"develop-cache")
        complete(env, runner, job, 0)
        trigger(env, pid, commit="bbbbbbb2222", branch="feature/x")
        job = claim(env, runner)[0]
        res = restore_cache(env, runner, job, "npm")
        assert res["hit"] and res["from_branch"] == "develop" and res["fallback"] is True

    def test_default_branch_hit_not_marked_fallback(self, env):
        pid, runner = self._seed_main(env)
        trigger(env, pid, commit="1111111111aa", branch="main")
        job = claim(env, runner)[0]
        res = restore_cache(env, runner, job, "npm")
        assert res["hit"] and res["fallback"] is False and res["from_branch"] == "main"


# ---------------------------------------------------------------------------
# Store 层：保留版本数 / 配额 / LRU / blob 引用计数
# ---------------------------------------------------------------------------


def _box_setup(box, caches=("npm",), retries=0, artifacts=("dist",)):
    pid = box.store.create_pipeline("bot", {
        "project": "acme", "name": "web",
        "spec": {"jobs": [{"name": "build", "commands": ["x"], "caches": list(caches),
                           "artifacts": list(artifacts), "retries": retries}]},
    })["pipeline"]["id"]
    runner = box.store.register_runner("bot", {"name": "r1", "labels": [], "capacity": 1, "lease_sec": 30})
    return pid, runner


def _save_and_finish(box, runner, pid, branch, name, data, commit="abcdef1234"):
    box.clock.advance(1.0)
    detail, _ = box.store.trigger("bot", pid, {"commit_sha": commit, "branch": branch})
    job = box.store.runner_claim(runner["runner_id"])[0]
    if data is not None:
        box.store.save_cache(runner["runner_id"], job["job_id"], name, job["fence"], job["lease_token"],
                             _b64(data))
    box.store.complete_job(runner["runner_id"], job["job_id"], job["fence"], job["lease_token"], 0)


class TestCacheEviction:
    def test_keep_versions_history(self, tmp_path):
        box = build_store(tmp_path, cache_keep_versions=2)
        pid, runner = _box_setup(box)
        _save_and_finish(box, runner, pid, "main", "npm", b"v1")
        _save_and_finish(box, runner, pid, "main", "npm", b"v2")
        _save_and_finish(box, runner, pid, "main", "npm", b"v3")
        rows = box.db.query("SELECT size FROM cache_entries WHERE pipeline_id=? ORDER BY size", (pid,))
        assert [r["size"] for r in rows] == [2, 2]
        view = box.store.get_cache_view(pid)
        assert len(view["pointers"]) == 1
        sizes = sorted(e["size"] for e in view["entries"])
        assert sizes == [2, 2]
        assert box.metrics.counter("kiln_cache_evictions_total") == 1
        assert not box.blobs.exists(box.blobs.digest(b"v1"))
        assert box.blobs.exists(box.blobs.digest(b"v3"))

    def test_keep_versions_one_keeps_only_pointer(self, tmp_path):
        box = build_store(tmp_path, cache_keep_versions=1)
        pid, runner = _box_setup(box)
        _save_and_finish(box, runner, pid, "main", "npm", b"v1")
        _save_and_finish(box, runner, pid, "main", "npm", b"v2")
        assert box.db.scalar("SELECT COUNT(*) FROM cache_entries") == 1
        assert box.db.scalar("SELECT size FROM cache_entries") == 2

    def test_branch_history_kept_separately(self, tmp_path):
        box = build_store(tmp_path, cache_keep_versions=1)
        pid, runner = _box_setup(box)
        _save_and_finish(box, runner, pid, "main", "npm", b"m1")
        _save_and_finish(box, runner, pid, "feat", "npm", b"f1")
        assert box.db.scalar("SELECT COUNT(*) FROM cache_entries") == 2
        assert box.db.scalar("SELECT COUNT(*) FROM cache_pointers") == 2

    def test_quota_evicts_lru_unreferenced(self, tmp_path):
        box = build_store(tmp_path, cache_keep_versions=5, cache_quota_bytes=2500)
        pid, runner = _box_setup(box)
        _save_and_finish(box, runner, pid, "main", "npm", b"a" * 1000)
        _save_and_finish(box, runner, pid, "main", "npm", b"b" * 1000)
        _save_and_finish(box, runner, pid, "main", "npm", b"c" * 1000)
        sizes = sorted(int(r["size"]) for r in box.db.query("SELECT size FROM cache_entries"))
        assert sizes == [1000, 1000]
        assert not box.blobs.exists(box.blobs.digest(b"a" * 1000))
        assert box.blobs.exists(box.blobs.digest(b"c" * 1000))

    def test_quota_prefers_unreferenced_over_recent(self, tmp_path):
        box = build_store(tmp_path, cache_keep_versions=5, cache_quota_bytes=2500)
        pid, runner = _box_setup(box)
        _save_and_finish(box, runner, pid, "main", "npm", b"a" * 1000)
        box.clock.advance(1)
        _save_and_finish(box, runner, pid, "main", "npm", b"b" * 1000)
        box.clock.advance(1)
        _save_and_finish(box, runner, pid, "main", "npm", b"c" * 1000)
        # 当前指针 c 被引用；a、b 都未引用，evict 最久未用的 a
        remaining = sorted(int(r["size"]) for r in box.db.query("SELECT size FROM cache_entries"))
        assert remaining == [1000, 1000]
        assert box.db.scalar("SELECT COUNT(*) FROM cache_pointers") == 1

    def test_quota_evicts_referenced_pointer_when_needed(self, tmp_path):
        box = build_store(tmp_path, cache_keep_versions=5, cache_quota_bytes=1500)
        pid, runner = _box_setup(box)
        _save_and_finish(box, runner, pid, "main", "npm", b"a" * 1000)
        box.clock.advance(5)
        _save_and_finish(box, runner, pid, "feat", "npm", b"b" * 1000)
        total = box.db.scalar("SELECT COALESCE(SUM(size),0) FROM cache_entries")
        assert total <= 1500
        assert box.db.scalar("SELECT COUNT(*) FROM cache_pointers") == 1
        assert box.db.scalar("SELECT branch FROM cache_pointers") == "feat"

    def test_hard_quota_smaller_than_entry(self, tmp_path):
        box = build_store(tmp_path, cache_keep_versions=5, cache_quota_bytes=500)
        pid, runner = _box_setup(box)
        _save_and_finish(box, runner, pid, "main", "npm", b"z" * 1000)
        assert box.db.scalar("SELECT COUNT(*) FROM cache_entries") == 0
        assert box.db.scalar("SELECT COUNT(*) FROM cache_pointers") == 0
        assert not box.blobs.exists(box.blobs.digest(b"z" * 1000))

    def test_history_entries_are_first_to_go_before_quota(self, tmp_path):
        box = build_store(tmp_path, cache_keep_versions=5, cache_quota_bytes=10_000)
        pid, runner = _box_setup(box)
        for i in range(3):
            box.clock.advance(1)
            _save_and_finish(box, runner, pid, "main", "npm", bytes([65 + i]) * 500)
        assert box.db.scalar("SELECT COUNT(*) FROM cache_entries") == 3
        assert box.metrics.counter("kiln_cache_evictions_total") == 0


class TestBlobDedupeAndShared:
    def test_identical_content_dedupes_blob(self, tmp_path):
        box = build_store(tmp_path)
        pid, runner = _box_setup(box, caches=("npm", "pip"))
        worker = box.store.register_runner("bot", {"name": "w2", "labels": [], "capacity": 1, "lease_sec": 30})
        detail, _ = box.store.trigger("bot", pid, {"commit_sha": "abcdef1234", "branch": "main"})
        jobs = box.store.runner_claim(runner["runner_id"])[0]
        data = b"identical-payload"
        box.store.save_cache(runner["runner_id"], jobs["job_id"], "npm", jobs["fence"], jobs["lease_token"],
                             _b64(data))
        box.store.save_cache(runner["runner_id"], jobs["job_id"], "pip", jobs["fence"], jobs["lease_token"],
                             _b64(data))
        box.store.upload_artifact(runner["runner_id"], jobs["job_id"], "dist",
                                  jobs["fence"], jobs["lease_token"], _b64(data))
        box.store.complete_job(runner["runner_id"], jobs["job_id"], jobs["fence"], jobs["lease_token"], 0)
        entries = box.db.query("SELECT sha256 FROM cache_entries")
        arts = box.db.query("SELECT sha256 FROM artifacts")
        assert len({r["sha256"] for r in entries}) == 1
        files = [f for _, _, fs in os.walk(box.blobs.root) for f in fs]
        assert len(files) == 1
        assert arts[0]["sha256"] == entries[0]["sha256"]
        assert worker["runner_id"] and detail["status"] == "queued"

    def test_evicted_cache_blob_kept_while_artifact_references(self, tmp_path):
        box = build_store(tmp_path, cache_keep_versions=1)
        pid, runner = _box_setup(box)
        data = b"shared-between-cache-and-artifact"
        _save_and_finish_with_artifact(box, runner, pid, data)
        assert box.blobs.exists(box.blobs.digest(data))
        box.clock.advance(1)
        _save_and_finish(box, runner, pid, "main", "npm", b"new-cache-version")
        # 旧缓存条目被淘汰，但产物仍引用同一 blob
        assert box.db.scalar("SELECT COUNT(*) FROM cache_entries") == 1
        assert box.blobs.exists(box.blobs.digest(data))
        art = box.db.one("SELECT * FROM artifacts")
        payload = box.store.download_artifact(art["id"])
        assert payload["data"] == data

    def test_replacing_artifact_cleans_old_blob(self, tmp_path):
        box = build_store(tmp_path)
        pid, runner = _box_setup(box)
        detail, _ = box.store.trigger("bot", pid, {"commit_sha": "abcdef1234", "branch": "main"})
        job = box.store.runner_claim(runner["runner_id"])[0]
        box.store.upload_artifact(runner["runner_id"], job["job_id"], "dist",
                                  job["fence"], job["lease_token"], _b64(b"first-build"))
        box.store.upload_artifact(runner["runner_id"], job["job_id"], "dist",
                                  job["fence"], job["lease_token"], _b64(b"second-build"))
        arts = box.store.list_artifacts(detail["id"])
        assert len(arts) == 1 and arts[0]["size"] == len(b"second-build")
        assert not box.blobs.exists(box.blobs.digest(b"first-build"))
        assert box.blobs.exists(box.blobs.digest(b"second-build"))


def _save_and_finish_with_artifact(box, runner, pid, data):
    detail, _ = box.store.trigger("bot", pid, {"commit_sha": "abcdef1234", "branch": "main"})
    job = box.store.runner_claim(runner["runner_id"])[0]
    box.store.save_cache(runner["runner_id"], job["job_id"], "npm", job["fence"], job["lease_token"], _b64(data))
    box.store.upload_artifact(runner["runner_id"], job["job_id"], "dist",
                              job["fence"], job["lease_token"], _b64(data))
    box.store.complete_job(runner["runner_id"], job["job_id"], job["fence"], job["lease_token"], 0)


class TestArtifacts:
    def test_upload_list_download(self, env):
        pid, run, runner = cache_env(env)
        job = claim(env, runner)[0]
        data = b"built-binary-v1.0.0"
        art = upload_artifact(env, runner, job, "dist", data)
        assert art["name"] == "dist" and art["size"] == len(data)
        assert art["sha256"] == env.app.state.blobs.digest(data)
        assert art["run_id"] == run["id"] and art["job_id"] == job["job_id"]
        listing = env.client.get(f"/api/runs/{run['id']}/artifacts", headers=auth(env.token)).json()
        assert listing["total"] == 1
        assert listing["items"][0]["job_name"] == "build"
        r = env.client.get(f"/api/artifacts/{art['id']}/download", headers=auth(env.token))
        assert r.status_code == 200 and r.content == data
        assert r.headers["X-Content-Sha256"] == art["sha256"]
        assert r.headers["X-Content-Type-Options"] == "nosniff"
        detail = env.client.get(f"/api/runs/{run['id']}", headers=auth(env.token)).json()
        assert len(detail["artifacts"]) == 1

    def test_artifact_kept_on_failed_job(self, env):
        pid, run, runner = cache_env(env)
        job = claim(env, runner)[0]
        upload_artifact(env, runner, job, "dist", b"debug-artifact")
        res = complete(env, runner, job, 2, note="failed after upload")
        assert res["status"] == "failed"
        listing = env.client.get(f"/api/runs/{run['id']}/artifacts", headers=auth(env.token)).json()
        assert listing["total"] == 1

    def test_artifact_undeclared_422(self, env):
        pid, run, runner = cache_env(env)
        job = claim(env, runner)[0]
        upload_artifact(env, runner, job, "other", b"x", expect=422)

    def test_artifact_bad_name_422(self, env):
        pid, run, runner = cache_env(env)
        job = claim(env, runner)[0]
        upload_artifact(env, runner, job, "Bad", b"x", expect=422)

    def test_artifact_wrong_lease_409(self, env):
        pid, run, runner = cache_env(env)
        job = claim(env, runner)[0]
        upload_artifact(env, runner, job, "dist", b"x", fence=job["fence"] + 1, expect=409)

    def test_artifact_too_large_413(self, env):
        pid, run, runner = cache_env(env)
        job = claim(env, runner)[0]
        upload_artifact(env, runner, job, "dist", b"x" * (128 * 1024 + 1), expect=413)

    def test_artifact_invalid_base64_422(self, env):
        pid, run, runner = cache_env(env)
        job = claim(env, runner)[0]
        r = env.client.post(
            f"/api/runners/{runner['runner_id']}/jobs/{job['job_id']}/artifacts/dist",
            json={"fence": job["fence"], "lease_token": job["lease_token"], "data_b64": "%%%"},
            headers=rhead(runner),
        )
        assert r.status_code == 422

    def test_artifact_upload_after_cancel_409(self, env):
        pid, run, runner = cache_env(env)
        job = claim(env, runner)[0]
        env.client.post(f"/api/runs/{run['id']}/cancel", json={}, headers=auth(env.token))
        upload_artifact(env, runner, job, "dist", b"late", expect=409)

    def test_artifact_missing_download_404(self, env):
        assert env.client.get("/api/artifacts/art_missing/download", headers=auth(env.token)).status_code == 404

    def test_artifacts_unknown_run_404(self, env):
        assert env.client.get("/api/runs/run_missing/artifacts", headers=auth(env.token)).status_code == 404


class TestBlobCorruption:
    def test_cache_restore_detects_corruption(self, env):
        pid, run, runner = cache_env(env)
        job = claim(env, runner)[0]
        data = b"cache-payload-integrity"
        save_cache(env, runner, job, "npm", data)
        complete(env, runner, job, 0)
        sha = env.app.state.blobs.digest(data)
        with open(env.app.state.blobs.path_for(sha), "wb") as fh:
            fh.write(b"tampered")
        trigger(env, pid, commit="1234567890ab", branch="main")
        job2 = claim(env, runner)[0]
        r = env.client.post(
            f"/api/runners/{runner['runner_id']}/jobs/{job2['job_id']}/cache/npm/restore",
            json={"fence": job2["fence"], "lease_token": job2["lease_token"]},
            headers=rhead(runner),
        )
        assert r.status_code == 500
        assert r.json()["error"] == "blob_corrupted"

    def test_artifact_download_detects_corruption_and_missing(self, env):
        pid, run, runner = cache_env(env)
        job = claim(env, runner)[0]
        data = b"artifact-payload-integrity"
        art = upload_artifact(env, runner, job, "dist", data)
        path = env.app.state.blobs.path_for(art["sha256"])
        with open(path, "wb") as fh:
            fh.write(b"bitrot")
        r = env.client.get(f"/api/artifacts/{art['id']}/download", headers=auth(env.token))
        assert r.status_code == 500 and r.json()["error"] == "blob_corrupted"
        os.unlink(path)
        r = env.client.get(f"/api/artifacts/{art['id']}/download", headers=auth(env.token))
        assert r.status_code == 500 and r.json()["error"] == "blob_corrupted"
