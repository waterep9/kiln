"""流水线 spec 校验、DAG 编译与路径 glob 的单元测试（不经过 HTTP）。"""

from __future__ import annotations

import pytest

from kiln.errors import Invalid
from kiln.spec import (
    compile_spec,
    glob_to_regex,
    match_path,
    matches_any,
    should_skip,
    spec_sha256,
)


def base_jobs():
    return [
        {"name": "build", "commands": ["echo build"]},
        {"name": "test", "needs": ["build"], "commands": ["echo test"]},
    ]


class TestValidSpec:
    def test_minimal_defaults(self):
        c = compile_spec({"jobs": [{"name": "build", "commands": ["echo hi"]}]})
        job = c["jobs"][0]
        assert job["needs"] == []
        assert job["required_labels"] == []
        assert job["timeout_sec"] == 300
        assert job["retries"] == 0
        assert job["approval"] is False
        assert job["caches"] == [] and job["artifacts"] == [] and job["paths"] == []
        assert c["job_count"] == 1
        assert c["levels"] == {"build": 0}
        assert c["order"] == ["build"]

    def test_levels_diamond_and_order(self):
        c = compile_spec({"jobs": [
            {"name": "deploy", "needs": ["package", "test"], "commands": ["x"]},
            {"name": "package", "needs": ["build"], "commands": ["x"]},
            {"name": "test", "needs": ["build"], "commands": ["x"]},
            {"name": "build", "commands": ["x"]},
        ]})
        assert c["levels"] == {"build": 0, "package": 1, "test": 1, "deploy": 2}
        assert c["order"].index("build") < c["order"].index("package")
        assert c["order"].index("test") < c["order"].index("deploy")
        names = [j["name"] for j in c["jobs"]]
        assert names.index("build") < names.index("deploy")

    def test_approval_only_job_valid(self):
        c = compile_spec({"jobs": [{"name": "deploy", "approval": True}]})
        assert c["jobs"][0]["approval"] is True
        assert c["jobs"][0]["commands"] == []

    def test_duplicate_needs_and_labels_deduped(self):
        c = compile_spec({"jobs": [
            {"name": "a", "commands": ["x"]},
            {"name": "b", "needs": ["a", "a"], "required_labels": ["linux", "linux"],
             "commands": ["y"], "caches": ["npm", "npm"], "artifacts": ["dist", "dist"],
             "paths": ["src/**", "src/**"]},
        ]})
        b = c["jobs"][1]
        assert b["needs"] == ["a"]
        assert b["required_labels"] == ["linux"]
        assert b["caches"] == ["npm"]
        assert b["artifacts"] == ["dist"]
        assert b["paths"] == ["src/**"]

    def test_sha_is_stable_for_same_content(self):
        a = compile_spec({"jobs": base_jobs()})
        b = compile_spec({"jobs": base_jobs()})
        assert a["spec_sha256"] == b["spec_sha256"]
        assert spec_sha256({"jobs": a["jobs"]}) == a["spec_sha256"]

    def test_sha_changes_when_command_changes(self):
        jobs = base_jobs()
        a = compile_spec({"jobs": jobs})["spec_sha256"]
        jobs[0]["commands"] = ["echo changed"]
        assert compile_spec({"jobs": jobs})["spec_sha256"] != a

    def test_sha_changes_when_retries_changes(self):
        jobs = base_jobs()
        a = compile_spec({"jobs": jobs})["spec_sha256"]
        jobs[0]["retries"] = 2
        assert compile_spec({"jobs": jobs})["spec_sha256"] != a


class TestInvalidSpec:
    @pytest.mark.parametrize("raw", [None, [], "x", 42])
    def test_spec_must_be_object(self, raw):
        with pytest.raises(Invalid):
            compile_spec(raw)

    def test_unknown_top_level_key(self):
        with pytest.raises(Invalid) as ei:
            compile_spec({"jobs": base_jobs(), "version": 2})
        assert "version" in ei.value.detail["unknown"]

    def test_missing_or_empty_jobs(self):
        with pytest.raises(Invalid):
            compile_spec({})
        with pytest.raises(Invalid):
            compile_spec({"jobs": []})
        with pytest.raises(Invalid):
            compile_spec({"jobs": "build"})

    def test_too_many_jobs(self):
        jobs = [{"name": f"j{i}", "commands": ["x"]} for i in range(65)]
        with pytest.raises(Invalid) as ei:
            compile_spec({"jobs": jobs})
        assert ei.value.detail["max"] == 64

    def test_job_not_object(self):
        with pytest.raises(Invalid):
            compile_spec({"jobs": ["build"]})

    def test_unknown_job_key(self):
        with pytest.raises(Invalid) as ei:
            compile_spec({"jobs": [{"name": "build", "commands": ["x"], "shell": "bash"}]})
        assert "shell" in ei.value.detail["unknown"]

    @pytest.mark.parametrize("name", ["", "Build", "1build", "build job", "build/ci", "a" * 40, 123])
    def test_bad_job_name(self, name):
        with pytest.raises(Invalid):
            compile_spec({"jobs": [{"name": name, "commands": ["x"]}]})

    def test_duplicate_job_name(self):
        with pytest.raises(Invalid) as ei:
            compile_spec({"jobs": [{"name": "a", "commands": ["x"]}, {"name": "a", "commands": ["y"]}]})
        assert ei.value.detail["name"] == "a"

    def test_self_dependency(self):
        with pytest.raises(Invalid):
            compile_spec({"jobs": [{"name": "a", "needs": ["a"], "commands": ["x"]}]})

    def test_missing_dependency(self):
        with pytest.raises(Invalid) as ei:
            compile_spec({"jobs": [{"name": "a", "needs": ["ghost"], "commands": ["x"]}]})
        assert ei.value.detail["need"] == "ghost"

    def test_cycle_reports_path(self):
        with pytest.raises(Invalid) as ei:
            compile_spec({"jobs": [
                {"name": "a", "needs": ["c"], "commands": ["x"]},
                {"name": "b", "needs": ["a"], "commands": ["x"]},
                {"name": "c", "needs": ["b"], "commands": ["x"]},
            ]})
        cycle = ei.value.detail["cycle"]
        assert cycle[0] == cycle[-1] and len(cycle) == 4
        assert set(cycle[:-1]) == {"a", "b", "c"}

    def test_two_node_cycle(self):
        with pytest.raises(Invalid) as ei:
            compile_spec({"jobs": [
                {"name": "a", "needs": ["b"], "commands": ["x"]},
                {"name": "b", "needs": ["a"], "commands": ["x"]},
            ]})
        assert len(ei.value.detail["cycle"]) == 3

    def test_needs_must_be_strings(self):
        with pytest.raises(Invalid):
            compile_spec({"jobs": [{"name": "a", "needs": [1], "commands": ["x"]}]})

    def test_approval_with_commands_rejected(self):
        with pytest.raises(Invalid):
            compile_spec({"jobs": [{"name": "gate", "approval": True, "commands": ["x"]}]})

    def test_approval_with_retries_rejected(self):
        with pytest.raises(Invalid):
            compile_spec({"jobs": [{"name": "gate", "approval": True, "retries": 1}]})

    def test_approval_with_caches_rejected(self):
        with pytest.raises(Invalid):
            compile_spec({"jobs": [{"name": "gate", "approval": True, "caches": ["npm"]}]})

    def test_approval_with_artifacts_rejected(self):
        with pytest.raises(Invalid):
            compile_spec({"jobs": [{"name": "gate", "approval": True, "artifacts": ["dist"]}]})

    def test_approval_with_paths_rejected(self):
        with pytest.raises(Invalid):
            compile_spec({"jobs": [{"name": "gate", "approval": True, "paths": ["src/**"]}]})

    def test_approval_must_be_bool(self):
        with pytest.raises(Invalid):
            compile_spec({"jobs": [{"name": "gate", "approval": "yes"}]})

    def test_job_without_commands_rejected(self):
        with pytest.raises(Invalid):
            compile_spec({"jobs": [{"name": "build"}]})

    def test_blank_command_rejected(self):
        with pytest.raises(Invalid):
            compile_spec({"jobs": [{"name": "build", "commands": ["echo ok", "   "]}]})

    def test_command_too_long(self):
        with pytest.raises(Invalid):
            compile_spec({"jobs": [{"name": "build", "commands": ["x" * 2001]}]})

    def test_too_many_commands(self):
        with pytest.raises(Invalid):
            compile_spec({"jobs": [{"name": "build", "commands": ["x"] * 21}]})

    @pytest.mark.parametrize("retries", [-1, 4, True, "1", 1.5])
    def test_bad_retries(self, retries):
        with pytest.raises(Invalid):
            compile_spec({"jobs": [{"name": "build", "commands": ["x"], "retries": retries}]})

    @pytest.mark.parametrize("timeout", [0, -5, 3601, True, "60"])
    def test_bad_timeout(self, timeout):
        with pytest.raises(Invalid):
            compile_spec({"jobs": [{"name": "build", "commands": ["x"], "timeout_sec": timeout}]})

    @pytest.mark.parametrize("label", ["Linux", "bad label", "", "-x", "a" * 40])
    def test_bad_label(self, label):
        with pytest.raises(Invalid):
            compile_spec({"jobs": [{"name": "build", "commands": ["x"], "required_labels": [label]}]})

    def test_bad_cache_name(self):
        with pytest.raises(Invalid):
            compile_spec({"jobs": [{"name": "build", "commands": ["x"], "caches": ["Bad Name"]}]})

    def test_bad_artifact_name(self):
        with pytest.raises(Invalid):
            compile_spec({"jobs": [{"name": "build", "commands": ["x"], "artifacts": ["../etc"]}]})

    @pytest.mark.parametrize("pattern", ["/abs/path", "src/../etc", "src\\win", "src/a b", "src/$(x)", ""])
    def test_bad_path_pattern(self, pattern):
        with pytest.raises(Invalid):
            compile_spec({"jobs": [{"name": "build", "commands": ["x"], "paths": [pattern]}]})

    def test_too_many_paths(self):
        with pytest.raises(Invalid):
            compile_spec({"jobs": [{"name": "build", "commands": ["x"], "paths": [f"p{i}/**" for i in range(17)]}]})

    def test_paths_must_be_strings(self):
        with pytest.raises(Invalid):
            compile_spec({"jobs": [{"name": "build", "commands": ["x"], "paths": [123]}]})


class TestGlob:
    def test_star_does_not_cross_slash(self):
        assert match_path("src/*.py", "src/a.py")
        assert not match_path("src/*.py", "src/sub/a.py")

    def test_doublestar_crosses_slash(self):
        assert match_path("src/**", "src/a/b/c.py")
        assert match_path("src/**/*.py", "src/a/b.py")
        assert match_path("src/**/*.py", "src/b.py")  # **/ 可匹配零层
        assert not match_path("src/**", "docs/a.py")

    def test_root_star_md(self):
        assert match_path("*.md", "README.md")
        assert not match_path("*.md", "docs/README.md")

    def test_question_mark(self):
        assert match_path("src/v?.py", "src/v1.py")
        assert not match_path("src/v?.py", "src/v10.py")

    def test_regex_escapes_dots(self):
        assert "\\." in glob_to_regex("a.b")
        assert not match_path("a.b", "axb")

    def test_matches_any(self):
        assert matches_any(["docs/**", "*.md"], ["src/a.py", "CHANGELOG.md"])
        assert not matches_any(["docs/**"], ["src/a.py"])
        assert not matches_any([], ["src/a.py"])

    def test_should_skip(self):
        assert should_skip(["docs/**"], ["src/a.py"])
        assert not should_skip(["docs/**"], ["docs/guide.md"])
        assert not should_skip(["docs/**"], [])
        assert not should_skip([], ["src/a.py"])
        assert should_skip(["docs/**"], []) is False
