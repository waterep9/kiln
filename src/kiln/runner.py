"""拉取式构建执行器（runner）客户端守护进程。

真实执行 shell 命令并把 stdout/stderr 分行上报为日志；支持缓存归档（zip）的
恢复与成功后保存、产物文件上传（`<jobdir>/artifacts/<name>`）。所有写操作都带
`fence + lease_token`，一旦收到 409 lease_lost（被取消 / 租约过期回收 / 重试顶替）
立即放弃当前作业并继续轮询。
"""

from __future__ import annotations

import base64
import io
import os
import subprocess
import sys
import time
import zipfile
from pathlib import Path

import httpx


class LeaseLostSignal(Exception):
    pass


def _chunk_text(text: str, size: int = 3800) -> list[str]:
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    if not text:
        return []
    pieces: list[str] = []
    start = 0
    while start < len(text):
        end = min(len(text), start + size)
        nl = text.rfind("\n", start, end)
        if nl > start and end < len(text):
            end = nl + 1
        piece = text[start:end]
        if piece:
            pieces.append(piece)
        start = end
    return pieces


class RunnerClient:
    def __init__(
        self,
        base_url: str,
        runner_id: str,
        token: str,
        workdir: str = "data/runner-work",
        poll_interval: float = 0.25,
        client: httpx.Client | None = None,
    ) -> None:
        self.runner_id = runner_id
        self.workdir = Path(workdir)
        self.workdir.mkdir(parents=True, exist_ok=True)
        self.poll_interval = max(0.05, float(poll_interval))
        self.http = client or httpx.Client(
            base_url=base_url.rstrip("/"),
            headers={"X-Runner-Token": token},
            timeout=30.0,
            trust_env=False,
        )
        self._seq = 0

    def close(self) -> None:
        self.http.close()

    # ---- API 封装 ---------------------------------------------------------

    def _url(self, suffix: str) -> str:
        return f"/api/runners/{self.runner_id}{suffix}"

    def _post(self, suffix: str, payload: dict) -> dict:
        resp = self.http.post(self._url(suffix), json=payload)
        if resp.status_code == 409:
            raise LeaseLostSignal(resp.text[:200])
        resp.raise_for_status()
        return resp.json()

    def heartbeat(self) -> dict:
        return self._post("/heartbeat", {})

    def claim(self) -> list[dict]:
        return self._post("/claim", {}).get("jobs", [])

    def log(self, job: dict, text: str) -> None:
        for piece in _chunk_text(text):
            self._seq += 1
            self._post(
                f"/jobs/{job['job_id']}/logs",
                {"fence": job["fence"], "lease_token": job["lease_token"],
                 "seq": self._seq, "text": piece},
            )

    def complete(self, job: dict, exit_code: int, note: str = "") -> None:
        self._post(
            f"/jobs/{job['job_id']}/complete",
            {"fence": job["fence"], "lease_token": job["lease_token"],
             "exit_code": int(exit_code), "note": note},
        )

    # ---- 作业执行 ---------------------------------------------------------

    def _cache_dir(self, jobdir: Path, name: str) -> Path:
        return jobdir / ".kiln-cache" / name

    def _restore_caches(self, job: dict, jobdir: Path) -> None:
        for name in job.get("caches", []):
            result = self._post(
                f"/jobs/{job['job_id']}/cache/{name}/restore",
                {"fence": job["fence"], "lease_token": job["lease_token"]},
            )
            target = self._cache_dir(jobdir, name)
            if result.get("hit"):
                data = base64.b64decode(result["data_b64"])
                target.mkdir(parents=True, exist_ok=True)
                try:
                    with zipfile.ZipFile(io.BytesIO(data)) as zf:
                        zf.extractall(target)
                except zipfile.BadZipFile:
                    (target / "cache.bin").write_bytes(data)
                self.log(
                    job,
                    f"[kiln] 缓存 {name} 命中（来自分支 {result.get('from_branch')}，"
                    f"{result.get('size')} 字节）\n",
                )
            else:
                self.log(job, f"[kiln] 缓存 {name} 未命中\n")

    def _save_caches(self, job: dict, jobdir: Path) -> None:
        for name in job.get("caches", []):
            target = self._cache_dir(jobdir, name)
            if not target.exists():
                continue
            files = [p for p in target.rglob("*") if p.is_file()]
            if not files:
                continue
            buf = io.BytesIO()
            with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
                for p in files:
                    zf.write(p, arcname=p.relative_to(target).as_posix())
            data = buf.getvalue()
            try:
                saved = self._post(
                    f"/jobs/{job['job_id']}/cache/{name}/save",
                    {"fence": job["fence"], "lease_token": job["lease_token"],
                     "data_b64": base64.b64encode(data).decode("ascii")},
                )
                self.log(job, f"[kiln] 缓存 {name} 已暂存（{saved.get('size')} 字节）\n")
            except httpx.HTTPStatusError as exc:
                self.log(job, f"[kiln] 缓存 {name} 保存失败：HTTP {exc.response.status_code}\n")

    def _upload_artifacts(self, job: dict, jobdir: Path) -> None:
        for name in job.get("artifacts", []):
            path = jobdir / "artifacts" / name
            if not path.is_file():
                continue
            data = path.read_bytes()
            try:
                art = self._post(
                    f"/jobs/{job['job_id']}/artifacts/{name}",
                    {"fence": job["fence"], "lease_token": job["lease_token"],
                     "data_b64": base64.b64encode(data).decode("ascii")},
                )
                self.log(job, f"[kiln] 产物 {name} 已上传（{art.get('size')} 字节，sha256={art.get('sha256')[:12]}…）\n")
            except httpx.HTTPStatusError as exc:
                self.log(job, f"[kiln] 产物 {name} 上传失败：HTTP {exc.response.status_code}\n")

    def run_job(self, job: dict) -> None:
        self._seq = 0
        jobdir = self.workdir / job["run_id"] / job["name"]
        jobdir.mkdir(parents=True, exist_ok=True)
        env = dict(os.environ)
        env.update(job.get("env") or {})
        env["KILN_JOB_DIR"] = str(jobdir)
        env["PYTHONUNBUFFERED"] = "1"
        exit_code = 0
        note = ""
        deadline = time.monotonic() + float(job.get("timeout_sec") or 300)
        try:
            self.log(
                job,
                f"[kiln] 开始执行 {job.get('pipeline_name')}#{job['name']} "
                f"(run={job['run_id']}, attempt={job['attempt']}/{job['max_attempts']}, "
                f"branch={job['env'].get('KILN_BRANCH')})\n",
            )
            self._restore_caches(job, jobdir)
            for cmd in job.get("commands", []):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    exit_code = 124
                    note = "timeout"
                    self.log(job, "[kiln] 超过 timeout_sec，作业超时终止\n")
                    break
                self.log(job, f"$ {cmd}\n")
                try:
                    proc = subprocess.run(
                        cmd,
                        shell=True,
                        cwd=str(jobdir),
                        env=env,
                        capture_output=True,
                        text=True,
                        encoding="utf-8",
                        errors="replace",
                        timeout=remaining,
                    )
                except subprocess.TimeoutExpired as exc:
                    out = (exc.stdout or "") if isinstance(exc.stdout, str) else ""
                    err = (exc.stderr or "") if isinstance(exc.stderr, str) else ""
                    self.log(job, out + err)
                    self.log(job, "[kiln] 命令执行超时\n")
                    exit_code = 124
                    note = "timeout"
                    break
                output = (proc.stdout or "") + (proc.stderr or "")
                self.log(job, output)
                rc = proc.returncode
                if rc != 0:
                    exit_code = rc if 0 <= rc <= 255 else 1
                    note = f"command exited {exit_code}"
                    self.log(job, f"[kiln] 命令失败，退出码 {exit_code}\n")
                    break
            if exit_code == 0:
                self._save_caches(job, jobdir)
            self._upload_artifacts(job, jobdir)
            self.complete(job, exit_code, note)
        except LeaseLostSignal:
            return
        except httpx.HTTPStatusError as exc:
            sys.stderr.write(f"[kiln-runner] 作业 {job['job_id']} 上报失败: HTTP {exc.response.status_code}\n")

    def run_forever(self, stop_event=None, max_iterations: int | None = None,
                    idle_exit: float | None = None) -> int:
        iterations = 0
        idle_since: float | None = None
        try:
            while True:
                if stop_event is not None and stop_event.is_set():
                    break
                if max_iterations is not None and iterations >= max_iterations:
                    break
                iterations += 1
                try:
                    self.heartbeat()
                    jobs = self.claim()
                except httpx.HTTPError as exc:  # pragma: no cover - 网络抖动
                    sys.stderr.write(f"[kiln-runner] 心跳/领取失败: {exc}\n")
                    time.sleep(min(2.0, self.poll_interval * 4))
                    continue
                if not jobs:
                    if idle_exit is not None:
                        idle_since = idle_since or time.monotonic()
                        if time.monotonic() - idle_since >= idle_exit:
                            break
                    time.sleep(self.poll_interval)
                    continue
                idle_since = None
                for job in jobs:
                    self.run_job(job)
            return 0
        finally:
            self.close()
