"""命令行入口：serve / seed / verify / runner。"""

from __future__ import annotations

import argparse
import json
import sys

from . import __version__, security
from .db import Database


def _cmd_serve(args: argparse.Namespace) -> int:
    import uvicorn

    from .api import create_app

    app = create_app(db_path=args.db, token_file=args.token_file, blob_dir=args.blob_dir)
    uvicorn.run(app, host=args.host, port=args.port, log_level=args.log_level)
    return 0


def _cmd_seed(args: argparse.Namespace) -> int:
    from .seed import seed_demo

    summary = seed_demo(args.db, args.blob_dir, args.token_file)
    printable = {k: v for k, v in summary.items() if k not in ("tokens", "runners")}
    printable["token_count"] = len(summary.get("tokens", {}))
    printable["runner_count"] = len(summary.get("runners", {}))
    printable["tokens_file"] = summary.get("tokens_file")
    print(json.dumps(printable, ensure_ascii=False, indent=2))
    return 0


def _cmd_verify(args: argparse.Namespace) -> int:
    db = Database(args.db)
    chain = security.verify_audit_chain(db)
    runs_by_status: dict[str, int] = {}
    for row in db.query("SELECT status, COUNT(*) AS n FROM runs GROUP BY status"):
        runs_by_status[str(row["status"])] = int(row["n"])
    jobs_by_status: dict[str, int] = {}
    for row in db.query("SELECT status, COUNT(*) AS n FROM jobs GROUP BY status"):
        jobs_by_status[str(row["status"])] = int(row["n"])
    report = {
        "audit": chain,
        "tables": db.table_counts(),
        "runs_by_status": runs_by_status,
        "jobs_by_status": jobs_by_status,
    }
    print(json.dumps(report, ensure_ascii=False, indent=2))
    db.close()
    return 0 if chain.get("ok") else 1


def _cmd_runner(args: argparse.Namespace) -> int:
    from .runner import RunnerClient

    client = RunnerClient(
        args.base_url, args.runner_id, args.token,
        workdir=args.workdir, poll_interval=args.poll,
    )
    return client.run_forever(idle_exit=args.idle_exit)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="kiln", description="Kiln 持续集成构建流水线平台 CLI")
    parser.add_argument("--version", action="version", version=f"kiln {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    p_serve = sub.add_parser("serve", help="启动 HTTP 服务")
    p_serve.add_argument("--host", default="127.0.0.1")
    p_serve.add_argument("--port", type=int, default=8080)
    p_serve.add_argument("--db", default="data/kiln.db")
    p_serve.add_argument("--blob-dir", default="data/blobs")
    p_serve.add_argument("--token-file", default="data/admin.token")
    p_serve.add_argument("--log-level", default="info")
    p_serve.set_defaults(func=_cmd_serve)

    p_seed = sub.add_parser("seed", help="写入演示数据（要求空库）")
    p_seed.add_argument("--db", default="data/kiln.db")
    p_seed.add_argument("--blob-dir", default="data/blobs")
    p_seed.add_argument("--token-file", default="data/admin.token")
    p_seed.set_defaults(func=_cmd_seed)

    p_verify = sub.add_parser("verify", help="校验审计哈希链并输出库统计")
    p_verify.add_argument("--db", default="data/kiln.db")
    p_verify.set_defaults(func=_cmd_verify)

    p_runner = sub.add_parser("runner", help="以拉取模式运行构建执行器")
    p_runner.add_argument("--base-url", default="http://127.0.0.1:8080")
    p_runner.add_argument("--runner-id", required=True)
    p_runner.add_argument("--token", required=True)
    p_runner.add_argument("--workdir", default="data/runner-work")
    p_runner.add_argument("--poll", type=float, default=0.25)
    p_runner.add_argument("--idle-exit", type=float, default=None,
                          help="连续空闲多少秒后自动退出（默认一直运行）")
    p_runner.set_defaults(func=_cmd_runner)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
