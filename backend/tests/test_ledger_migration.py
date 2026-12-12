"""校验台账从 JSON 模块迁移到逐条记录表的切换契约。"""

import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from app import ledger_migration
from app.services import service_for
from app.store import Store


REPORT_17 = {
    "id": 17, "status": "已确认", "pending": False, "abnormal": True,
    "任务编号": "T-17", "校验行数": "3", "通过行数": "1", "异常行数": "2",
    "登记编号": "RPT-17", "负责人": "qa", "生效版本": "1.0", "附注": "",
}
ANOMALY_51 = {
    "id": 51, "status": "已确认", "pending": False, "abnormal": True,
    "报告编号": "17", "行号": "1", "字段名": "金额", "异常原因": "越界",
    "登记编号": "ANOM-17-51", "负责人": "qa", "生效版本": "1.0", "附注": "",
}
ANOMALY_52 = {
    "id": 52, "status": "待确认", "pending": True, "abnormal": True,
    "报告编号": "17", "行号": "2", "字段名": "日期", "异常原因": "格式",
    "登记编号": "ANOM-17-52", "负责人": "qa", "生效版本": "1.0", "附注": "",
}


def make_legacy(path: Path, modules: dict[str, list[dict]] | None = None) -> None:
    modules = modules or {
        "report": [REPORT_17],
        "anomaly": [ANOMALY_51, ANOMALY_52],
    }
    db = sqlite3.connect(path)
    try:
        db.execute("CREATE TABLE modules(name TEXT PRIMARY KEY, records TEXT NOT NULL)")
        db.executemany(
            "INSERT INTO modules VALUES (?,?)",
            [(name, json.dumps(rows, ensure_ascii=False)) for name, rows in modules.items()],
        )
        db.commit()
    finally:
        db.close()


def legacy_write(path: Path, module: str, change) -> None:
    """模拟旧服务的业务写入：读整模块 JSON、修改、提交。"""
    db = sqlite3.connect(path, timeout=10, isolation_level=None)
    try:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT records FROM modules WHERE name=?", (module,)).fetchone()
        rows = json.loads(row[0])
        change(rows)
        db.execute(
            "UPDATE modules SET records=? WHERE name=?",
            (json.dumps(rows, ensure_ascii=False), module),
        )
        db.execute("COMMIT")
    finally:
        db.close()


def legacy_rows(path: Path, module: str) -> list[dict]:
    db = sqlite3.connect(path)
    try:
        row = db.execute("SELECT records FROM modules WHERE name=?", (module,)).fetchone()
        return json.loads(row[0])
    finally:
        db.close()


class MigrationTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.path = Path(temp) / "workbench.sqlite3"
        make_legacy(self.path)
        self.enterContext(patch.dict(os.environ, {"WORKBENCH_DB": str(self.path)}))

    def service(self) -> Store:
        return Store()

    def test_switch_preserves_ids_status_and_report_link(self):
        receipt = ledger_migration.migrate(self.path)
        self.assertEqual(receipt["state"], "switched")
        self.assertTrue(receipt["verification"]["legacy_matches_ledger"])
        self.assertEqual(receipt["stock"]["total_before"], 3)
        self.assertEqual(receipt["stock"]["total_after"], 3)
        self.assertGreaterEqual(len(receipt["receipt_digest"]), 32)

        store = self.service()
        self.assertEqual(store.mode(), "switched")
        report = store.find("report", 17)
        self.assertEqual(report, REPORT_17)
        anomalies = store.rows("anomaly")
        self.assertEqual([row["id"] for row in anomalies], [51, 52])
        self.assertEqual({row["报告编号"] for row in anomalies}, {"17"})
        self.assertEqual([row["status"] for row in anomalies], ["已确认", "待确认"])

    def test_reviewer_withdraws_report_while_copy_runs(self):
        def during_copy(module, record):
            if module == "report":
                def withdraw(rows):
                    rows[0]["status"] = "已撤回"
                    rows[0]["pending"] = True
                legacy_write(self.path, "report", withdraw)

        receipt = ledger_migration.migrate(self.path, copy_hook=during_copy)
        self.assertEqual(receipt["state"], "switched")
        changes = receipt["confirmed_changes"]
        self.assertEqual(changes["events"], 1)
        self.assertEqual(
            changes["items"][0]["updated"],
            [{"id": 17, "status_before": "已确认", "status_after": "已撤回"}],
        )

        store = self.service()
        self.assertEqual(store.find("report", 17)["status"], "已撤回")
        # 复核员凭旧报告编号仍能取到同一批异常明细，且状态未被迁移改动。
        anomalies = [
            row for row in store.rows("anomaly") if str(row["报告编号"]) == "17"
        ]
        self.assertEqual([row["id"] for row in anomalies], [51, 52])
        self.assertEqual(anomalies[1]["status"], "待确认")

    def test_pipeline_writes_during_copy_remain_visible(self):
        def during_copy(module, record):
            if module == "anomaly" and record["id"] == 52:
                legacy_write(
                    self.path, "report",
                    lambda rows: rows.append({
                        "id": 18, "status": "已确认", "pending": False,
                        "abnormal": True, "任务编号": "T-18", "校验行数": "5",
                        "通过行数": "3", "异常行数": "2", "登记编号": "RPT-18",
                        "负责人": "pipeline", "生效版本": "1.0", "附注": "",
                    }),
                )
                legacy_write(
                    self.path, "anomaly",
                    lambda rows: rows.extend([
                        {**ANOMALY_51, "id": 53, "报告编号": "18",
                         "登记编号": "ANOM-18-53", "status": "已确认", "pending": False},
                        {**ANOMALY_51, "id": 54, "报告编号": "18",
                         "登记编号": "ANOM-18-54", "status": "已确认", "pending": False},
                    ]),
                )

        receipt = ledger_migration.migrate(self.path, copy_hook=during_copy)
        store = self.service()
        self.assertEqual(
            [(row["id"], row["status"]) for row in store.rows("report")],
            [(17, "已确认"), (18, "已确认")],
        )
        self.assertEqual([row["id"] for row in store.rows("anomaly")], [51, 52, 53, 54])
        added = {
            item["module"]: [entry["id"] for entry in item["added"]]
            for item in receipt["confirmed_changes"]["items"]
        }
        self.assertEqual(added.get("report"), [18])
        self.assertEqual(receipt["confirmed_changes"]["events"], 2)

    def test_interrupted_before_receipt_resumes_without_losing_acknowledged_write(self):
        def fault(stage):
            if stage == "before_receipt_commit":
                raise RuntimeError("interrupted")

        with self.assertRaises(RuntimeError):
            ledger_migration.migrate(self.path, fault_hook=fault)
        self.assertEqual(ledger_migration.status(self.path)["state"], "copying")
        self.assertIsNone(ledger_migration.receipt(self.path))

        # 回执未生效时旧服务仍可提交，并把成功回执发给了调用方。
        legacy_write(
            self.path, "report",
            lambda rows: rows.append({
                "id": 18, "status": "已确认", "pending": False, "abnormal": False,
                "任务编号": "T-18", "校验行数": "1", "通过行数": "1",
                "异常行数": "0", "登记编号": "RPT-18", "负责人": "qa",
                "生效版本": "1.0", "附注": "",
            }),
        )

        resumed = ledger_migration.resume_if_needed(self.path)
        self.assertEqual(resumed["state"], "switched")
        self.assertTrue(resumed["verification"]["legacy_matches_ledger"])
        store = self.service()
        self.assertIsNotNone(store.find("report", 18))

        # 再次启动不会产生第二份台账记录。
        self.assertIsNone(ledger_migration.resume_if_needed(self.path))
        db = sqlite3.connect(self.path)
        try:
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM ledger_migrations").fetchone()[0], 1
            )
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM ledger_records").fetchone()[0], 4
            )
        finally:
            db.close()

    def test_repeat_migrate_returns_first_receipt_and_no_duplicates(self):
        first = ledger_migration.migrate(self.path)
        second = ledger_migration.migrate(self.path)
        self.assertEqual(first["migration_id"], second["migration_id"])
        self.assertEqual(first["receipt_digest"], second["receipt_digest"])
        db = sqlite3.connect(self.path)
        try:
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM ledger_migrations").fetchone()[0], 1
            )
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM ledger_records").fetchone()[0], 3
            )
        finally:
            db.close()

        # 切换后旧库的表被冻结，避免又写出第二份台账。
        with self.assertRaises(sqlite3.IntegrityError):
            legacy_write(self.path, "report", lambda rows: rows[0].update(status="已撤回"))

    def test_reads_do_not_straddle_switch(self):
        first = ledger_migration.migrate(self.path, cutover=False)
        self.assertEqual(first["state"], "copying")
        store = self.service()
        self.assertEqual(store.mode(), "copying")
        # 未切换时读旧库；记录表即使已有副本，也不与旧库混读。
        legacy_write(self.path, "report", lambda rows: rows[0].update(status="已撤回"))
        self.assertEqual(store.find("report", 17)["status"], "已撤回")

        ledger_migration.migrate(self.path)
        self.assertEqual(store.mode(), "switched")
        self.assertEqual(store.find("report", 17)["status"], "已撤回")

    def test_one_read_snapshot_never_mixes_old_and_new(self):
        store = self.service()
        # 快照读取与切换并发：旧库与台账都用 WAL，读不会阻塞切换。
        with store.read_snapshot():
            before_report = store.find("report", 17)
            before_anomalies = [row["id"] for row in store.rows("anomaly")]
            # 另一个进程在本次读取期间完成切换并撤回报告 17。
            ledger_migration.migrate(self.path)
            legacy_write_is_blocked = True
            with self.assertRaises(sqlite3.IntegrityError):
                legacy_write(self.path, "report", lambda rows: rows[0].update(status="已撤回"))
            self.assertEqual(store.find("report", 17), before_report)
            self.assertEqual([row["id"] for row in store.rows("anomaly")], before_anomalies)
            self.assertTrue(legacy_write_is_blocked)
        # 离开快照后才看到新读路径的一致结果。
        self.assertEqual(store.mode(), "switched")
        self.assertEqual(store.find("report", 17)["status"], "已确认")
        self.assertEqual([row["id"] for row in store.rows("anomaly")], [51, 52])

    def test_reviewer_actions_after_switch_keep_anomaly_status(self):
        ledger_migration.migrate(self.path)
        report_service = service_for("report")
        anomaly_service = service_for("anomaly")
        report_service.run_action(17, "撤回记录")
        anomaly_service.run_action(52, "确认异常")
        store = self.service()
        # 旧报告编号仍指向同一批异常明细，未被撤回的明细保持原状态。
        linked = [
            row for row in store.rows("anomaly") if str(row["报告编号"]) == "17"
        ]
        self.assertEqual(
            [(row["id"], row["status"]) for row in linked],
            [(51, "已确认"), (52, "已确认")],
        )
        self.assertEqual(store.find("report", 17)["status"], "已撤回")

    def test_drill_on_snapshot_leaves_source_untouched(self):
        source_bytes = self.path.read_bytes()
        workdir = Path(tempfile.mkdtemp())
        output = workdir / "drill.json"
        exit_code = __import__("app.ledger_cli", fromlist=["main"]).main(
            ["drill", "--snapshot", str(self.path), "--workdir", str(workdir),
             "--report-id", "17", "--json-output", str(output)]
        )
        self.assertEqual(exit_code, 0)
        summary = json.loads(output.read_text())
        self.assertTrue(summary["ok"])
        self.assertEqual(summary["report_checks"][0]["anomaly_ids"], [51, 52])
        self.assertEqual(self.path.read_bytes(), source_bytes)
        self.assertEqual(self.service().mode(), "legacy")

    def test_action_on_ledger_writes_per_record(self):
        ledger_migration.migrate(self.path)
        store = self.service()
        report_service = service_for("report")
        entry, message = report_service.run_action(17, "撤回记录")
        self.assertEqual(entry["status"], "已撤回")
        self.assertIn("撤回", message)
        self.assertEqual(store.find("report", 17)["status"], "已撤回")
        self.assertEqual(store.find("anomaly", 51)["status"], "已确认")
        # 新登记继续取当前最大整数 id + 1。
        created, missing = report_service.create_entry(
            {"任务编号": "T-19", "校验行数": "1", "通过行数": "1"}
        )
        self.assertEqual(missing, [])
        self.assertEqual(created["id"], 18)

    def test_legacy_mode_still_works_before_migration(self):
        store = self.service()
        self.assertEqual(store.mode(), "legacy")
        modules = {row["name"]: row for row in store.overview()["modules"]}
        self.assertEqual(modules["report"]["created"], 1)
        self.assertEqual(modules["anomaly"]["created"], 2)
        self.assertEqual(store.find("report", 17)["status"], "已确认")


if __name__ == "__main__":
    unittest.main()
