"""流水线 CRUD 与不可变版本（HTTP 层）。"""

from __future__ import annotations

from helpers import auth, create_pipeline, simple_jobs, trigger


class TestCreate:
    def test_create_returns_pipeline_and_version(self, env):
        data = create_pipeline(env, description="前端流水线")
        p = data["pipeline"]
        v = data["version"]
        assert p["project"] == "acme" and p["name"] == "web"
        assert p["default_branch"] == "main"
        assert p["concurrency"] == {"group_by": "none", "cancel_in_progress": False}
        assert p["latest_version_no"] == 1
        assert v["version_no"] == 1 and v["created_by"] == "bootstrap-admin"
        assert v["spec"]["levels"] == {"build": 0, "test": 1}
        assert v["spec"]["job_count"] == 2
        assert v["spec"]["jobs"][0]["timeout_sec"] == 300
        assert len(v["spec_sha256"]) == 64

    def test_create_writes_audit(self, env):
        data = create_pipeline(env)
        rows = env.client.get("/api/audit", params={"action": "pipeline.created"},
                              headers=auth(env.token)).json()["items"]
        assert len(rows) == 1
        assert rows[0]["target"] == data["pipeline"]["id"]
        assert rows[0]["detail"]["version_no"] == 1
        assert rows[0]["detail"]["jobs"] == 2

    def test_duplicate_pipeline_conflict(self, env):
        create_pipeline(env)
        r = env.client.post("/api/pipelines", json={
            "project": "acme", "name": "web", "spec": {"jobs": simple_jobs()},
        }, headers=auth(env.token))
        assert r.status_code == 409
        assert r.json()["error"] == "conflict"

    def test_same_name_different_project_ok(self, env):
        create_pipeline(env, project="acme")
        create_pipeline(env, project="other")
        items = env.client.get("/api/pipelines", headers=auth(env.token)).json()["items"]
        assert len(items) == 2

    def test_bad_slug_rejected(self, env):
        for project, name in [("Acme", "web"), ("acme", "Web App"), ("-acme", "web"), ("acme", "w" * 60)]:
            r = env.client.post("/api/pipelines", json={
                "project": project, "name": name, "spec": {"jobs": simple_jobs()},
            }, headers=auth(env.token))
            assert r.status_code == 422, (project, name, r.text)

    def test_bad_default_branch_rejected(self, env):
        r = env.client.post("/api/pipelines", json={
            "project": "acme", "name": "web", "default_branch": "bad branch!",
            "spec": {"jobs": simple_jobs()},
        }, headers=auth(env.token))
        assert r.status_code == 422

    def test_bad_concurrency_values_rejected(self, env):
        for conc in [
            {"group_by": "team"},
            {"group_by": "branch", "cancel_in_progress": "yes"},
            {"group_by": "none", "cancel_in_progress": True},
            {"group_by": "branch", "extra": 1},
        ]:
            r = env.client.post("/api/pipelines", json={
                "project": "acme", "name": "web", "concurrency": conc,
                "spec": {"jobs": simple_jobs()},
            }, headers=auth(env.token))
            assert r.status_code == 422, conc

    def test_valid_concurrency_accepted(self, env):
        data = create_pipeline(env, name="ml", concurrency={"group_by": "branch", "cancel_in_progress": True})
        assert data["pipeline"]["concurrency"] == {"group_by": "branch", "cancel_in_progress": True}

    def test_invalid_spec_422_and_nothing_created(self, env):
        r = env.client.post("/api/pipelines", json={
            "project": "acme", "name": "web",
            "spec": {"jobs": [{"name": "a", "needs": ["a"], "commands": ["x"]}]},
        }, headers=auth(env.token))
        assert r.status_code == 422
        assert r.json()["error"] == "invalid"
        assert env.client.get("/api/pipelines", headers=auth(env.token)).json()["total"] == 0

    def test_missing_field_422_validation_format(self, env):
        r = env.client.post("/api/pipelines", json={"project": "acme"}, headers=auth(env.token))
        assert r.status_code == 422
        body = r.json()
        assert body["error"] == "validation_error"
        assert isinstance(body["detail"], list)

    def test_description_too_long(self, env):
        r = env.client.post("/api/pipelines", json={
            "project": "acme", "name": "web", "description": "x" * 501,
            "spec": {"jobs": simple_jobs()},
        }, headers=auth(env.token))
        assert r.status_code == 422


class TestRead:
    def test_get_pipeline_detail(self, env):
        data = create_pipeline(env)
        pid = data["pipeline"]["id"]
        detail = env.client.get(f"/api/pipelines/{pid}", headers=auth(env.token)).json()
        assert detail["id"] == pid
        assert detail["active_runs"] == 0 and detail["last_run"] is None
        assert detail["versions"][0]["version_no"] == 1
        assert detail["spec"]["job_count"] == 2
        assert len(detail["spec_sha256"]) == 64

    def test_list_pipelines_summary(self, env):
        a = create_pipeline(env, name="web")["pipeline"]["id"]
        create_pipeline(env, name="api")
        trigger(env, a)
        items = env.client.get("/api/pipelines", headers=auth(env.token)).json()["items"]
        assert [i["name"] for i in items] == ["api", "web"]
        web = items[1]
        assert web["runs_total"] == 1 and web["active_runs"] == 1
        assert web["last_run"]["status"] == "queued"
        api = items[0]
        assert api["last_run"] is None and api["runs_total"] == 0

    def test_unknown_pipeline_404(self, env):
        r = env.client.get("/api/pipelines/plt_missing", headers=auth(env.token))
        assert r.status_code == 404
        assert r.json()["error"] == "not_found"

    def test_unknown_version_404(self, env):
        pid = create_pipeline(env)["pipeline"]["id"]
        r = env.client.get(f"/api/pipelines/{pid}/versions/9", headers=auth(env.token))
        assert r.status_code == 404


class TestVersions:
    def test_update_spec_creates_new_version(self, env):
        data = create_pipeline(env)
        pid = data["pipeline"]["id"]
        v1_sha = data["version"]["spec_sha256"]
        jobs = simple_jobs()
        jobs[0]["commands"] = ["echo build v2"]
        r = env.client.put(f"/api/pipelines/{pid}/spec", json={"spec": {"jobs": jobs}},
                           headers=auth(env.token))
        assert r.status_code == 200
        v2 = r.json()
        assert v2["version_no"] == 2
        assert v2["spec_sha256"] != v1_sha
        assert v2["spec"]["jobs"][0]["commands"] == ["echo build v2"]
        old = env.client.get(f"/api/pipelines/{pid}/versions/1", headers=auth(env.token)).json()
        assert old["spec_sha256"] == v1_sha
        assert old["spec"]["jobs"][0]["commands"] == ["echo build"]
        detail = env.client.get(f"/api/pipelines/{pid}", headers=auth(env.token)).json()
        assert detail["latest_version_no"] == 2
        assert [v["version_no"] for v in detail["versions"]] == [2, 1]

    def test_same_content_rejected(self, env):
        pid = create_pipeline(env)["pipeline"]["id"]
        r = env.client.put(f"/api/pipelines/{pid}/spec", json={"spec": {"jobs": simple_jobs()}},
                           headers=auth(env.token))
        assert r.status_code == 409
        assert r.json()["detail"]["version_no"] == 1

    def test_revert_to_older_content_allowed_as_new_version(self, env):
        pid = create_pipeline(env)["pipeline"]["id"]
        jobs = simple_jobs()
        jobs[0]["commands"] = ["echo v2"]
        env.client.put(f"/api/pipelines/{pid}/spec", json={"spec": {"jobs": jobs}}, headers=auth(env.token))
        r = env.client.put(f"/api/pipelines/{pid}/spec", json={"spec": {"jobs": simple_jobs()}},
                           headers=auth(env.token))
        assert r.status_code == 200
        assert r.json()["version_no"] == 3

    def test_invalid_new_spec_keeps_versions(self, env):
        pid = create_pipeline(env)["pipeline"]["id"]
        r = env.client.put(f"/api/pipelines/{pid}/spec",
                           json={"spec": {"jobs": [{"name": "a", "needs": ["b"], "commands": ["x"]},
                                                   {"name": "b", "needs": ["a"], "commands": ["y"]}]}},
                           headers=auth(env.token))
        assert r.status_code == 422
        detail = env.client.get(f"/api/pipelines/{pid}", headers=auth(env.token)).json()
        assert detail["latest_version_no"] == 1

    def test_update_spec_unknown_pipeline_404(self, env):
        r = env.client.put("/api/pipelines/plt_nope/spec", json={"spec": {"jobs": simple_jobs()}},
                           headers=auth(env.token))
        assert r.status_code == 404

    def test_trigger_can_pin_old_version(self, env):
        data = create_pipeline(env)
        pid = data["pipeline"]["id"]
        jobs = simple_jobs() + [{"name": "extra", "commands": ["echo extra"]}]
        env.client.put(f"/api/pipelines/{pid}/spec", json={"spec": {"jobs": jobs}},
                       headers=auth(env.token))
        run = trigger(env, pid, version_no=1).json()
        assert run["version_no"] == 1 and run["jobs_total"] == 2
        run2 = trigger(env, pid).json()
        assert run2["version_no"] == 2 and run2["jobs_total"] == 3
        r = trigger(env, pid, version_no=99)
        assert r.status_code == 404

    def test_audit_records_version_created(self, env):
        pid = create_pipeline(env)["pipeline"]["id"]
        jobs = simple_jobs()
        jobs[0]["commands"] = ["echo v2"]
        env.client.put(f"/api/pipelines/{pid}/spec", json={"spec": {"jobs": jobs}}, headers=auth(env.token))
        rows = env.client.get("/api/audit", params={"action": "pipeline.version_created"},
                              headers=auth(env.token)).json()["items"]
        assert len(rows) == 1 and rows[0]["detail"]["version_no"] == 2


class TestMeta:
    def test_patch_meta(self, env):
        pid = create_pipeline(env)["pipeline"]["id"]
        r = env.client.patch(f"/api/pipelines/{pid}", json={
            "description": "新描述", "default_branch": "develop",
            "concurrency": {"group_by": "branch", "cancel_in_progress": True},
        }, headers=auth(env.token))
        assert r.status_code == 200
        body = r.json()
        assert body["description"] == "新描述"
        assert body["default_branch"] == "develop"
        assert body["concurrency"] == {"group_by": "branch", "cancel_in_progress": True}
        assert body["latest_version_no"] == 1  # 元数据更新不产生新版本

    def test_patch_empty_payload_422(self, env):
        pid = create_pipeline(env)["pipeline"]["id"]
        r = env.client.patch(f"/api/pipelines/{pid}", json={}, headers=auth(env.token))
        assert r.status_code == 422

    def test_patch_bad_branch_422(self, env):
        pid = create_pipeline(env)["pipeline"]["id"]
        r = env.client.patch(f"/api/pipelines/{pid}", json={"default_branch": "x y"},
                             headers=auth(env.token))
        assert r.status_code == 422

    def test_patch_missing_pipeline_404(self, env):
        r = env.client.patch("/api/pipelines/plt_missing", json={"description": "x"},
                             headers=auth(env.token))
        assert r.status_code == 404
