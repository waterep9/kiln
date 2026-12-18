"""HTTP 测试辅助：让各测试文件只描述业务断言。"""

from __future__ import annotations

import base64
import io
import zipfile


def auth(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


def create_key(env, name: str, scopes: list[str], token: str | None = None) -> str:
    r = env.client.post("/api/keys", json={"name": name, "scopes": scopes}, headers=auth(token or env.token))
    assert r.status_code == 201, r.text
    return r.json()["token"]


def simple_jobs() -> list[dict]:
    return [
        {"name": "build", "commands": ["echo build"]},
        {"name": "test", "needs": ["build"], "commands": ["echo test"]},
    ]


def create_pipeline(env, name="web", project="acme", jobs=None, concurrency=None,
                    default_branch="main", token=None, expect=201, description="") -> dict:
    body = {
        "project": project,
        "name": name,
        "description": description,
        "default_branch": default_branch,
        "spec": {"jobs": jobs if jobs is not None else simple_jobs()},
    }
    if concurrency is not None:
        body["concurrency"] = concurrency
    r = env.client.post("/api/pipelines", json=body, headers=auth(token or env.token))
    assert r.status_code == expect, r.text
    return r.json()


def trigger(env, pid, commit="abcdef1234567", branch="main", changed_paths=None, token=None,
            headers=None, priority=0, version_no=None, expect=201) -> dict:
    payload = {"commit_sha": commit, "branch": branch, "priority": priority}
    if changed_paths is not None:
        payload["changed_paths"] = changed_paths
    if version_no is not None:
        payload["version_no"] = version_no
    h = auth(token or env.token)
    if headers:
        h.update(headers)
    return env.client.post(f"/api/pipelines/{pid}/trigger", json=payload, headers=h)


def register(env, name="r1", labels=None, capacity=1, lease_sec=30.0, token=None, expect=201) -> dict:
    body = {"name": name, "labels": labels or [], "capacity": capacity, "lease_sec": lease_sec}
    r = env.client.post("/api/runners", json=body, headers=auth(token or env.token))
    assert r.status_code == expect, r.text
    return r.json()


def rhead(runner: dict) -> dict:
    return {"X-Runner-Token": runner["runner_token"]}


def claim(env, runner, max_jobs=None) -> list[dict]:
    body = {} if max_jobs is None else {"max_jobs": max_jobs}
    r = env.client.post(f"/api/runners/{runner['runner_id']}/claim", json=body, headers=rhead(runner))
    assert r.status_code == 200, r.text
    return r.json()["jobs"]


def lease_of(job: dict) -> dict:
    return {"fence": job["fence"], "lease_token": job["lease_token"]}


def complete(env, runner, job, exit_code=0, tests=None, note="", expect=200, fence=None,
             lease_token=None) -> dict:
    payload = {
        "fence": job["fence"] if fence is None else fence,
        "lease_token": job["lease_token"] if lease_token is None else lease_token,
        "exit_code": exit_code,
    }
    if tests is not None:
        payload["tests"] = tests
    if note:
        payload["note"] = note
    r = env.client.post(f"/api/runners/{runner['runner_id']}/jobs/{job['job_id']}/complete",
                        json=payload, headers=rhead(runner))
    assert r.status_code == expect, r.text
    return r.json()


def send_log(env, runner, job, seq, text, expect=200, fence=None, lease_token=None) -> dict:
    payload = {
        "fence": job["fence"] if fence is None else fence,
        "lease_token": job["lease_token"] if lease_token is None else lease_token,
        "seq": seq, "text": text,
    }
    r = env.client.post(f"/api/runners/{runner['runner_id']}/jobs/{job['job_id']}/logs",
                        json=payload, headers=rhead(runner))
    assert r.status_code == expect, r.text
    return r.json()


def _b64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def save_cache(env, runner, job, name, data: bytes, expect=200, fence=None, lease_token=None) -> dict:
    payload = {
        "fence": job["fence"] if fence is None else fence,
        "lease_token": job["lease_token"] if lease_token is None else lease_token,
        "data_b64": _b64(data),
    }
    r = env.client.post(f"/api/runners/{runner['runner_id']}/jobs/{job['job_id']}/cache/{name}/save",
                        json=payload, headers=rhead(runner))
    assert r.status_code == expect, r.text
    return r.json()


def restore_cache(env, runner, job, name, expect=200, fence=None, lease_token=None) -> dict:
    payload = {
        "fence": job["fence"] if fence is None else fence,
        "lease_token": job["lease_token"] if lease_token is None else lease_token,
    }
    r = env.client.post(f"/api/runners/{runner['runner_id']}/jobs/{job['job_id']}/cache/{name}/restore",
                        json=payload, headers=rhead(runner))
    assert r.status_code == expect, r.text
    return r.json()


def upload_artifact(env, runner, job, name, data: bytes, expect=200, fence=None, lease_token=None) -> dict:
    payload = {
        "fence": job["fence"] if fence is None else fence,
        "lease_token": job["lease_token"] if lease_token is None else lease_token,
        "data_b64": _b64(data),
    }
    r = env.client.post(f"/api/runners/{runner['runner_id']}/jobs/{job['job_id']}/artifacts/{name}",
                        json=payload, headers=rhead(runner))
    assert r.status_code == expect, r.text
    return r.json()


def zip_b64(files: dict[str, str]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, content in files.items():
            zf.writestr(name, content)
    return buf.getvalue()


def job_by_name(run: dict, name: str) -> dict:
    return next(j for j in run["jobs"] if j["name"] == name)


def sleep_sweep(env, seconds: float) -> dict:
    """推进逻辑时钟并调用一次巡检。"""
    env.clock.advance(seconds)
    return env.store.sweep()
