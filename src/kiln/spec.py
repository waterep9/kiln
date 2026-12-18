"""流水线定义（Pipeline Spec）校验、DAG 编译与路径过滤。

设计取舍：spec 是纯数据（JSON），服务端 **fail-closed** 校验——
未知字段、非法名、悬空依赖、环、审批门带命令/缓存/产物、越界数值一律在
建模时就拒绝（422），绝不"忽略不认识的键继续跑"。规范化后的 spec 计算
sha256 作为版本指纹：内容相同不产生新版本（409），运行永远钉住具体 version。
"""

from __future__ import annotations

import hashlib
import json
import re
from typing import Any

from .errors import Invalid

JOB_NAME_RE = re.compile(r"^[a-z][a-z0-9_-]{0,31}$")
LABEL_RE = re.compile(r"^[a-z0-9][a-z0-9_.-]{0,31}$")
CACHE_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,31}$")
ARTIFACT_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9_.-]{0,47}$")
PATH_CHARS_RE = re.compile(r"^[A-Za-z0-9_.*?/@+\-]+$")

SPEC_KEYS = {"jobs"}
JOB_KEYS = {
    "name",
    "needs",
    "commands",
    "required_labels",
    "timeout_sec",
    "retries",
    "approval",
    "caches",
    "artifacts",
    "paths",
}

MAX_JOBS = 64
MAX_COMMANDS = 20
MAX_COMMAND_CHARS = 2000
MAX_LABELS = 8
MAX_CACHES = 8
MAX_ARTIFACTS = 8
MAX_PATHS = 16
MAX_TIMEOUT = 3600
MAX_RETRIES = 3


def canonical_json(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def spec_sha256(spec: dict) -> str:
    return hashlib.sha256(canonical_json(spec).encode("utf-8")).hexdigest()


def _bad(message: str, **detail: Any) -> Invalid:
    return Invalid(message, **detail)


def _str_list(value: Any, field: str, where: str, max_len: int) -> list[str]:
    if value is None:
        return []
    if not isinstance(value, list):
        raise _bad(f"jobs[{where}].{field} 必须是字符串数组", field=field)
    if len(value) > max_len:
        raise _bad(f"jobs[{where}].{field} 数量超过上限 {max_len}", field=field, max=max_len)
    out: list[str] = []
    for item in value:
        if not isinstance(item, str):
            raise _bad(f"jobs[{where}].{field} 只能包含字符串", field=field)
        if item not in out:
            out.append(item)
    return out


def _check_path_pattern(pattern: str, where: str) -> str:
    if not pattern or len(pattern) > 128:
        raise _bad(f"jobs[{where}].paths 模式长度非法", pattern=pattern)
    if pattern.startswith("/") or ".." in pattern.split("/") or "\\" in pattern:
        raise _bad(f"jobs[{where}].paths 模式不能是绝对路径或包含 ..", pattern=pattern)
    if not PATH_CHARS_RE.match(pattern):
        raise _bad(f"jobs[{where}].paths 含非法字符", pattern=pattern)
    return pattern


def glob_to_regex(pattern: str) -> str:
    """把仓库路径 glob 翻成正则：`**` 跨目录，`*` 不跨 `/`，`?` 单字符。"""
    out: list[str] = ["^"]
    i = 0
    n = len(pattern)
    while i < n:
        ch = pattern[i]
        if ch == "*":
            if i + 1 < n and pattern[i + 1] == "*":
                # `**/` 可匹配零层目录
                if i + 2 < n and pattern[i + 2] == "/":
                    out.append("(?:.*/)?")
                    i += 3
                    continue
                out.append(".*")
                i += 2
                continue
            out.append("[^/]*")
            i += 1
            continue
        if ch == "?":
            out.append("[^/]")
            i += 1
            continue
        out.append(re.escape(ch))
        i += 1
    out.append("$")
    return "".join(out)


def match_path(pattern: str, path: str) -> bool:
    return re.match(glob_to_regex(pattern), path) is not None


def matches_any(patterns: list[str], changed_paths: list[str]) -> bool:
    for pattern in patterns:
        for path in changed_paths:
            if match_path(pattern, path):
                return True
    return False


def should_skip(path_filters: list[str], changed_paths: list[str]) -> bool:
    """带 paths 过滤的作业：触发了变更路径且无一命中才跳过；未提供变更列表时保守全跑。"""
    if not path_filters or not changed_paths:
        return False
    return not matches_any(path_filters, changed_paths)


def _find_cycle(needs_map: dict[str, list[str]]) -> list[str] | None:
    """DFS 找一条环路径，返回 [a, b, ..., a]。"""
    state: dict[str, int] = {name: 0 for name in needs_map}
    stack: list[str] = []
    pos: dict[str, int] = {}

    def dfs(node: str) -> list[str] | None:
        state[node] = 1
        pos[node] = len(stack)
        stack.append(node)
        for dep in needs_map[node]:
            if state[dep] == 0:
                found = dfs(dep)
                if found:
                    return found
            elif state[dep] == 1:
                return stack[pos[dep]:] + [dep]
        stack.pop()
        pos.pop(node)
        state[node] = 2
        return None

    for name in sorted(needs_map):
        if state[name] == 0:
            found = dfs(name)
            if found:
                return found
    return None


def compile_spec(raw: Any) -> dict:
    """校验并规范化 spec，返回带 levels/order/job_count/jobs 的编译结果。"""
    if not isinstance(raw, dict):
        raise _bad("spec 必须是对象")
    unknown_top = sorted(set(raw) - SPEC_KEYS)
    if unknown_top:
        raise _bad("spec 含未知字段", unknown=unknown_top, allowed=sorted(SPEC_KEYS))
    raw_jobs = raw.get("jobs")
    if not isinstance(raw_jobs, list) or not raw_jobs:
        raise _bad("spec.jobs 必须是非空数组")
    if len(raw_jobs) > MAX_JOBS:
        raise _bad(f"作业数超过上限 {MAX_JOBS}", count=len(raw_jobs), max=MAX_JOBS)

    normalized: list[dict] = []
    seen: set[str] = set()
    for idx, raw_job in enumerate(raw_jobs):
        where = str(idx)
        if not isinstance(raw_job, dict):
            raise _bad(f"jobs[{where}] 必须是对象")
        unknown = sorted(set(raw_job) - JOB_KEYS)
        if unknown:
            raise _bad("作业含未知字段", job=where, unknown=unknown, allowed=sorted(JOB_KEYS))
        name = raw_job.get("name")
        if not isinstance(name, str) or not JOB_NAME_RE.match(name):
            raise _bad(f"jobs[{where}].name 非法（小写字母开头，[a-z0-9_-]{{0,31}}）", name=name)
        if name in seen:
            raise _bad("作业名重复", name=name)
        seen.add(name)

        needs = _str_list(raw_job.get("needs"), "needs", name, MAX_JOBS)
        if name in needs:
            raise _bad("作业不能依赖自身", name=name)

        approval = raw_job.get("approval", False)
        if not isinstance(approval, bool):
            raise _bad("approval 必须是布尔值", job=name)

        commands = _str_list(raw_job.get("commands"), "commands", name, MAX_COMMANDS)
        for cmd in commands:
            if not cmd.strip():
                raise _bad("命令不能为空", job=name)
            if len(cmd) > MAX_COMMAND_CHARS:
                raise _bad(f"单条命令长度超过上限 {MAX_COMMAND_CHARS}", job=name)

        retries = raw_job.get("retries", 0)
        if isinstance(retries, bool) or not isinstance(retries, int):
            raise _bad("retries 必须是整数", job=name)
        if retries < 0 or retries > MAX_RETRIES:
            raise _bad(f"retries 必须在 0..{MAX_RETRIES}", job=name)

        timeout_sec = raw_job.get("timeout_sec", 300)
        if isinstance(timeout_sec, bool) or not isinstance(timeout_sec, int):
            raise _bad("timeout_sec 必须是整数", job=name)
        if timeout_sec < 1 or timeout_sec > MAX_TIMEOUT:
            raise _bad(f"timeout_sec 必须在 1..{MAX_TIMEOUT}", job=name)

        labels = _str_list(raw_job.get("required_labels"), "required_labels", name, MAX_LABELS)
        for label in labels:
            if not LABEL_RE.match(label):
                raise _bad("required_labels 含非法标签", job=name, label=label)

        caches = _str_list(raw_job.get("caches"), "caches", name, MAX_CACHES)
        for cache in caches:
            if not CACHE_NAME_RE.match(cache):
                raise _bad("caches 含非法名称", job=name, cache=cache)

        artifacts = _str_list(raw_job.get("artifacts"), "artifacts", name, MAX_ARTIFACTS)
        for art in artifacts:
            if not ARTIFACT_NAME_RE.match(art):
                raise _bad("artifacts 含非法名称", job=name, artifact=art)

        raw_paths = raw_job.get("paths")
        if raw_paths is None:
            paths: list[str] = []
        elif not isinstance(raw_paths, list) or len(raw_paths) > MAX_PATHS:
            raise _bad("paths 必须是最多 %d 项的字符串数组" % MAX_PATHS, job=name)
        else:
            paths = []
            for item in raw_paths:
                if not isinstance(item, str):
                    raise _bad("paths 只能包含字符串", job=name)
                cleaned = _check_path_pattern(item, name)
                if cleaned not in paths:
                    paths.append(cleaned)

        if approval:
            if commands:
                raise _bad("审批门作业不能声明 commands", job=name)
            if retries:
                raise _bad("审批门作业不能声明 retries", job=name)
            if caches:
                raise _bad("审批门作业不能声明 caches", job=name)
            if artifacts:
                raise _bad("审批门作业不能声明 artifacts", job=name)
            if paths:
                raise _bad("审批门作业不能声明 paths 过滤", job=name)
        elif not commands:
            raise _bad("非审批门作业至少需要一条命令", job=name)

        normalized.append(
            {
                "name": name,
                "needs": needs,
                "commands": commands,
                "required_labels": labels,
                "timeout_sec": timeout_sec,
                "retries": retries,
                "approval": approval,
                "caches": caches,
                "artifacts": artifacts,
                "paths": paths,
            }
        )

    needs_map = {job["name"]: list(job["needs"]) for job in normalized}
    for job in normalized:
        for dep in job["needs"]:
            if dep not in seen:
                raise _bad("依赖了不存在的作业", job=job["name"], need=dep)
    for job in normalized:
        job["needs"] = sorted(job["needs"])

    cycle = _find_cycle(needs_map)
    if cycle:
        raise _bad("作业依赖存在环", cycle=cycle)

    levels: dict[str, int] = {}
    order: list[str] = []
    remaining = {job["name"]: set(job["needs"]) for job in normalized}
    while remaining:
        ready = sorted(name for name, deps in remaining.items() if not deps)
        if not ready:  # pragma: no cover - 上面已判环
            raise _bad("作业依赖无法拓扑排序")
        for name in ready:
            levels[name] = 0 if not needs_map[name] else 1 + max(levels[d] for d in needs_map[name])
            order.append(name)
            del remaining[name]
        for deps in remaining.values():
            deps.difference_update(ready)

    # 规范化排序：按拓扑层再按原声明顺序
    decl_index = {job["name"]: i for i, job in enumerate(normalized)}
    normalized.sort(key=lambda job: (levels[job["name"]], decl_index[job["name"]]))

    return {
        "jobs": normalized,
        "levels": levels,
        "order": order,
        "job_count": len(normalized),
        "spec_sha256": spec_sha256({"jobs": normalized}),
    }
