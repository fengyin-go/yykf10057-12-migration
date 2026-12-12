"""校验台账迁移的切换回执、存量核对与演练入口。

日常用法（在隔离环境对旧库快照演练）::

    python -m app.ledger_cli drill --snapshot legacy.sqlite3 --workdir /tmp/drill

部署切换::

    python -m app.ledger_cli switch           # 切换、生成回执并立即核对
    python -m app.ledger_cli migrate          # 只切换并生成回执
    python -m app.ledger_cli receipt          # 打印已生效回执
    python -m app.ledger_cli verify           # 重新比对旧库与记录表
    python -m app.ledger_cli status           # 当前读路径与进度

``switch`` / ``migrate`` 的退出码：0=已生效或本次生效；2=回执未生效（需人工核对）；
已在同一旧库上切换过时直接返回首次回执，不会产生第二份台账记录。
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shutil
import sqlite3
import sys

from app import ledger_migration


def _print(value: object) -> None:
    print(json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True))


def _snapshot_copy(source: Path, workdir: Path) -> Path:
    """把旧库连同 WAL 一起复制成演练快照；绝不改动源库。"""
    workdir.mkdir(parents=True, exist_ok=True)
    target = workdir / "snapshot.sqlite3"
    source_db = sqlite3.connect(source)
    try:
        target_db = sqlite3.connect(target)
        try:
            source_db.backup(target_db)
        finally:
            target_db.close()
    finally:
        source_db.close()
    return target


def _assert_not_source(source: Path, workdir: Path) -> None:
    if source.resolve() == (workdir / "snapshot.sqlite3").resolve():
        raise SystemExit("演练输出目录不能指向源旧库本身")
    if source.resolve().is_relative_to(workdir.resolve()):
        raise SystemExit("演练输出目录不能包含源旧库")


def command_status(args: argparse.Namespace) -> int:
    _print(ledger_migration.status(args.db))
    return 0


def command_receipt(args: argparse.Namespace) -> int:
    value = ledger_migration.receipt(args.db)
    if value is None:
        _print({"state": ledger_migration.status(args.db)["state"], "receipt": None})
        return 2
    _print(value)
    return 0


def command_verify(args: argparse.Namespace) -> int:
    try:
        result = ledger_migration.verify(args.db)
    except ledger_migration.MigrationError as error:
        _print({"ok": False, "message": str(error)})
        return 2
    _print(result)
    return 0 if result["legacy_matches_ledger"] else 1


def command_migrate(args: argparse.Namespace) -> int:
    try:
        receipt = ledger_migration.migrate(args.db)
    except ledger_migration.MigrationError as error:
        _print({"ok": False, "message": str(error)})
        return 2
    _print(receipt)
    return 0 if receipt.get("state") == "switched" else 2


def command_switch(args: argparse.Namespace) -> int:
    """部署前停写检查：确认没有未完成的旧库写入，再切换。"""
    try:
        receipt = ledger_migration.migrate(args.db)
        audit = ledger_migration.verify(args.db)
    except ledger_migration.MigrationError as error:
        _print({"ok": False, "message": str(error)})
        return 2
    ok = (
        receipt.get("state") == "switched"
        and audit["legacy_matches_ledger"]
        and all(entry["ids_preserved"] for entry in receipt["stock"]["modules"])
    )
    _print({"ok": ok, "receipt": receipt, "post_switch_audit": audit})
    return 0 if ok else 2


def _write_or_print(value: object, output: str | None) -> None:
    if output:
        Path(output).write_text(
            json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        return
    _print(value)


def command_drill(args: argparse.Namespace) -> int:
    """在旧库快照上演练：一次不生效的预演，再一次真实切换。"""
    source = Path(args.snapshot).expanduser().resolve()
    workdir = Path(args.workdir).expanduser().resolve()
    _assert_not_source(source, workdir)
    if workdir.exists():
        shutil.rmtree(workdir)
    snapshot = _snapshot_copy(source, workdir)

    preview = ledger_migration.migrate(snapshot, cutover=False)
    applied = ledger_migration.migrate(snapshot)
    rerun = ledger_migration.migrate(snapshot)

    report_checks = []
    snapshot_db = ledger_migration.connect(snapshot)
    try:
        for report_id in args.report_id:
            report = ledger_migration.read_module(snapshot_db, "report")
            match = next((row for row in report if int(row["id"]) == report_id), None)
            anomalies = [
                row for row in ledger_migration.read_module(snapshot_db, "anomaly")
                if str(row.get("报告编号")) == str(report_id)
            ]
            report_checks.append(
                {
                    "report_id": report_id,
                    "found": match is not None,
                    "status": (match or {}).get("status"),
                    "anomaly_ids": sorted(int(row["id"]) for row in anomalies),
                }
            )
    finally:
        snapshot_db.close()

    summary = {
        "ok": applied["state"] == "switched"
        and applied["verification"]["legacy_matches_ledger"]
        and preview["verification"]["legacy_matches_ledger"],
        "snapshot": str(snapshot),
        "preview": {
            "state": preview["state"],
            "stock_before": preview["stock"]["total_before"],
            "stock_after": preview["stock"]["total_after"],
            "loose_ends": preview["verification"]["mismatches"],
        },
        "applied": {
            "state": applied["state"],
            "receipt_digest": applied["receipt_digest"],
            "stock_before": applied["stock"]["total_before"],
            "stock_after": applied["stock"]["total_after"],
            "confirmed_changes": applied["confirmed_changes"],
            "verified": applied["verification"]["legacy_matches_ledger"],
        },
        "rerun_same_receipt": rerun["receipt_digest"] == applied["receipt_digest"],
        "report_checks": report_checks,
    }
    _write_or_print(summary, getattr(args, "json_output", None))
    return 0 if summary["ok"] else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="app.ledger_cli")
    parser.add_argument(
        "--db",
        default=os.environ.get("WORKBENCH_DB", "runtime/workbench.sqlite3"),
        help="旧库路径，默认取 WORKBENCH_DB",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("status", help="当前读路径与迁移进度").set_defaults(func=command_status)
    sub.add_parser("receipt", help="打印已生效的切换回执").set_defaults(func=command_receipt)
    sub.add_parser("verify", help="重新比对旧库与记录表").set_defaults(func=command_verify)
    sub.add_parser("migrate", help="执行切换并生成回执").set_defaults(func=command_migrate)
    sub.add_parser(
        "switch", help="执行切换、生成回执并立即做切换后核对"
    ).set_defaults(func=command_switch)

    drill = sub.add_parser("drill", help="在旧库快照上隔离演练")
    drill.add_argument("--snapshot", required=True, help="旧库文件（只读复制）")
    drill.add_argument("--workdir", required=True, help="演练工作目录")
    drill.add_argument(
        "--report-id", type=int, action="append", default=[],
        help="需要核对的报告编号，可重复",
    )
    drill.add_argument(
        "--json-output", default=None,
        help="把演练结论写入文件（部署回执可长期保留）",
    )
    drill.set_defaults(func=command_drill)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    args.db = str(Path(args.db).expanduser())
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
