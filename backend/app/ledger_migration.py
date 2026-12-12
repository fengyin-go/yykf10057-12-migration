"""校验台账存储切换：把每模块一条 JSON 的旧库复制到逐条可访问的记录表。

旧库（``modules(name, records)``）在迁移期间仍可读写。迁移在旧库上安装
写入日志触发器，因此任何已经提交的旧库修改都会与日志在同一个事务里落盘，
不会出现“回了成功回执但新库没有”的情况。

切换分三步：

1. ``copying``：建立新表、安装触发器，并分批把旧库快照复制到新表；
2. 复制期间旧库的每次提交都追加到 ``ledger_write_journal``；
3. ``switched``：在同一个 ``BEGIN IMMEDIATE`` 事务里重放日志、逐模块比对
   旧库与新表、写入切换回执并切换读路径。事务提交前中断，回执不生效，
   下次启动会从 ``copying`` 继续，已确认的修改仍在日志里。

同一个旧库（按真实路径识别）只会有一条迁移记录；重复执行返回首次回执。
"""
from __future__ import annotations

from contextlib import closing
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import time
from typing import Any, Callable

SCHEMA = """
CREATE TABLE IF NOT EXISTS modules (
    name TEXT PRIMARY KEY,
    records TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS ledger_modules (
    module TEXT PRIMARY KEY,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS ledger_records (
    module TEXT NOT NULL,
    id INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT '',
    pending INTEGER NOT NULL DEFAULT 0,
    abnormal INTEGER NOT NULL DEFAULT 0,
    payload TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (module, id)
);
CREATE INDEX IF NOT EXISTS ix_ledger_records_module_status
    ON ledger_records (module, status);

CREATE TABLE IF NOT EXISTS ledger_migrations (
    source_path TEXT PRIMARY KEY,
    migration_id TEXT NOT NULL,
    state TEXT NOT NULL,
    started_at TEXT NOT NULL,
    switched_at TEXT,
    journal_watermark INTEGER NOT NULL DEFAULT 0,
    snapshot_json TEXT NOT NULL DEFAULT '{}',
    receipt_json TEXT
);

CREATE TABLE IF NOT EXISTS ledger_write_journal (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    source_path TEXT NOT NULL,
    module TEXT NOT NULL,
    payload TEXT NOT NULL,
    captured_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_ledger_write_journal_source
    ON ledger_write_journal (source_path, seq);

CREATE TABLE IF NOT EXISTS ledger_control (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""

# 旧库写入触发器：迁移期间把整模块的最新 JSON 记入日志；切换后拒绝旧写入。
# 触发器与业务 UPDATE 处于同一事务，因此“日志已记”等价于“旧库修改已确认”。
TRIGGERS = """
CREATE TRIGGER IF NOT EXISTS ledger_capture_insert
AFTER INSERT ON modules
WHEN EXISTS (SELECT 1 FROM ledger_control WHERE key = 'active_source')
BEGIN
    INSERT INTO ledger_write_journal(source_path, module, payload, captured_at)
    VALUES ((SELECT value FROM ledger_control WHERE key = 'active_source'),
            NEW.name, NEW.records,
            strftime('%Y-%m-%dT%H:%M:%fZ', 'now'));
END;

CREATE TRIGGER IF NOT EXISTS ledger_capture_update
AFTER UPDATE OF records ON modules
WHEN EXISTS (SELECT 1 FROM ledger_control WHERE key = 'active_source')
BEGIN
    INSERT INTO ledger_write_journal(source_path, module, payload, captured_at)
    VALUES ((SELECT value FROM ledger_control WHERE key = 'active_source'),
            NEW.name, NEW.records,
            strftime('%Y-%m-%dT%H:%M:%fZ', 'now'));
END;

CREATE TRIGGER IF NOT EXISTS ledger_capture_delete
AFTER DELETE ON modules
WHEN EXISTS (SELECT 1 FROM ledger_control WHERE key = 'active_source')
BEGIN
    INSERT INTO ledger_write_journal(source_path, module, payload, captured_at)
    VALUES ((SELECT value FROM ledger_control WHERE key = 'active_source'),
            OLD.name, '[]',
            strftime('%Y-%m-%dT%H:%M:%fZ', 'now'));
END;

CREATE TRIGGER IF NOT EXISTS ledger_block_insert
BEFORE INSERT ON modules
WHEN EXISTS (SELECT 1 FROM ledger_control
             WHERE key = 'migration_state' AND value = 'switched')
BEGIN
    SELECT RAISE(ABORT, 'ledger already switched to record tables');
END;

CREATE TRIGGER IF NOT EXISTS ledger_block_update
BEFORE UPDATE ON modules
WHEN EXISTS (SELECT 1 FROM ledger_control
             WHERE key = 'migration_state' AND value = 'switched')
BEGIN
    SELECT RAISE(ABORT, 'ledger already switched to record tables');
END;

CREATE TRIGGER IF NOT EXISTS ledger_block_delete
BEFORE DELETE ON modules
WHEN EXISTS (SELECT 1 FROM ledger_control
             WHERE key = 'migration_state' AND value = 'switched')
BEGIN
    SELECT RAISE(ABORT, 'ledger already switched to record tables');
END;
"""

CONTROL_STATE = "migration_state"
CONTROL_SOURCE = "active_source"


class MigrationError(RuntimeError):
    """迁移无法安全切换时抛出；旧库保持不变，可修复后重试。"""


def now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def connect(path: str | os.PathLike[str]) -> sqlite3.Connection:
    db = sqlite3.connect(str(path), timeout=30, isolation_level=None)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA busy_timeout=30000")
    return db


def ensure_schema(db: sqlite3.Connection, *, retries: int = 20) -> None:
    """建立台账表与触发器；必须在事务外调用。

    迁移可能和旧服务的写入同时启动，``journal_mode`` / DDL 会短暂争锁，
    因此这里按忙等重试，而不是直接失败。
    """
    for attempt in range(retries):
        try:
            mode = db.execute("PRAGMA journal_mode=WAL").fetchone()[0]
            del mode
            db.executescript(SCHEMA)
            db.executescript(TRIGGERS)
            return
        except sqlite3.OperationalError as error:
            if "locked" not in str(error) and "busy" not in str(error):
                raise
            if attempt == retries - 1:
                raise
            time.sleep(min(0.05 * (attempt + 1), 0.5))


def source_key(path: str | os.PathLike[str]) -> str:
    """同一旧库的稳定身份；快照副本换了路径即视为一次独立演练。"""
    return str(Path(path).expanduser().resolve())


def control_state(db: sqlite3.Connection) -> str:
    """``uninitialised``：还没有 ``modules`` 表；``legacy``：旧格式库。

    只要旧格式存在且尚未切换，读路径就停在旧库；没有台账控制表不等于
    迁移已经完成，否则旧库会在启动时被误判为已切换。
    """
    try:
        row = db.execute(
            "SELECT value FROM ledger_control WHERE key=?", (CONTROL_STATE,)
        ).fetchone()
    except sqlite3.OperationalError:
        row = None
    if row is not None:
        return str(row[0])
    try:
        legacy_exists = db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='modules'"
        ).fetchone()
    except sqlite3.OperationalError:
        legacy_exists = None
    return "legacy" if legacy_exists else "uninitialised"


def set_control(db: sqlite3.Connection, key: str, value: str) -> None:
    db.execute(
        "INSERT INTO ledger_control(key, value) VALUES (?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (key, value),
    )


def is_switched(db: sqlite3.Connection) -> bool:
    return control_state(db) == "switched"


def _normalise_id(module: str, value: Any) -> int:
    if isinstance(value, bool):
        raise MigrationError(f"模块 {module} 的 id 不是整数: {value!r}")
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.strip().isdigit():
        return int(value.strip())
    raise MigrationError(f"模块 {module} 的 id 不是整数: {value!r}")


def apply_module(db: sqlite3.Connection, module: str, records: list[dict[str, Any]]) -> None:
    """把某个模块的完整快照写入记录表；以 (module, id) 幂等覆盖。

    调用方负责事务边界。记录按原样保存在 payload 中，整数 id 与既有状态不变。
    """
    stamp = now()
    db.execute(
        "INSERT OR IGNORE INTO ledger_modules(module, created_at) VALUES (?, ?)",
        (module, stamp),
    )
    kept: set[int] = set()
    for record in records:
        if not isinstance(record, dict):
            raise MigrationError(f"模块 {module} 存在非对象记录")
        if "id" not in record:
            raise MigrationError(f"模块 {module} 存在缺少整数 id 的记录")
        record_id = _normalise_id(module, record["id"])
        if record_id in kept:
            raise MigrationError(f"模块 {module} 存在重复 id {record_id}，拒绝静默合并")
        kept.add(record_id)
        db.execute(
            "INSERT INTO ledger_records"
            "(module, id, status, pending, abnormal, payload, updated_at) "
            "VALUES (?,?,?,?,?,?,?) "
            "ON CONFLICT(module, id) DO UPDATE SET "
            "status=excluded.status, pending=excluded.pending, "
            "abnormal=excluded.abnormal, payload=excluded.payload, "
            "updated_at=excluded.updated_at",
            (
                module,
                record_id,
                str(record.get("status") or ""),
                1 if record.get("pending") else 0,
                1 if record.get("abnormal") else 0,
                json.dumps(record, ensure_ascii=False, separators=(",", ":")),
                stamp,
            ),
        )
    if kept:
        placeholders = ",".join("?" for _ in kept)
        db.execute(
            f"DELETE FROM ledger_records WHERE module=? AND id NOT IN ({placeholders})",
            (module, *sorted(kept)),
        )
    else:
        db.execute("DELETE FROM ledger_records WHERE module=?", (module,))


def read_module(db: sqlite3.Connection, module: str) -> list[dict[str, Any]]:
    return [
        json.loads(row["payload"])
        for row in db.execute(
            "SELECT payload FROM ledger_records WHERE module=? ORDER BY id", (module,)
        )
    ]


def read_legacy_module(db: sqlite3.Connection, module: str) -> list[dict[str, Any]]:
    row = db.execute("SELECT records FROM modules WHERE name=?", (module,)).fetchone()
    return json.loads(row[0]) if row else []


def read_legacy_modules(db: sqlite3.Connection) -> dict[str, list[dict[str, Any]]]:
    result: dict[str, list[dict[str, Any]]] = {}
    exists = db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='modules'"
    ).fetchone()
    if not exists:
        return result
    for row in db.execute("SELECT name, records FROM modules ORDER BY name"):
        try:
            records = json.loads(row["records"])
        except (TypeError, json.JSONDecodeError) as error:
            raise MigrationError(f"旧库模块 {row['name']} 的 JSON 无法解析") from error
        if not isinstance(records, list):
            raise MigrationError(f"旧库模块 {row['name']} 不是记录数组")
        result[row["name"]] = records
    return result


def read_ledger_modules(db: sqlite3.Connection) -> dict[str, list[dict[str, Any]]]:
    result: dict[str, list[dict[str, Any]]] = {}
    try:
        modules = [
            row[0] for row in db.execute("SELECT module FROM ledger_modules ORDER BY module")
        ]
    except sqlite3.OperationalError:
        modules = []
    for module in modules:
        result[module] = read_module(db, module)
    return result


def _count_and_digest(records: list[dict[str, Any]]) -> tuple[int, str]:
    pairs = sorted(
        (_normalise_id("?", record.get("id")), str(record.get("status") or ""))
        for record in records
    )
    encoded = json.dumps(pairs, ensure_ascii=False, separators=(",", ":")).encode()
    return len(pairs), hashlib.sha256(encoded).hexdigest()


def _stock_summary(modules: dict[str, list[dict[str, Any]]]) -> dict[str, Any]:
    entries = []
    for module in sorted(modules):
        count, digest = _count_and_digest(modules[module])
        entries.append({"module": module, "count": count, "digest": digest})
    return {"total": sum(entry["count"] for entry in entries), "modules": entries}


def _index_records(
    modules: dict[str, list[dict[str, Any]]]
) -> dict[str, dict[int, dict[str, Any]]]:
    return {
        module: {_normalise_id(module, record["id"]): record for record in records}
        for module, records in modules.items()
    }


def _diff_module(
    before: dict[int, dict[str, Any]], after: dict[int, dict[str, Any]]
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[int]]:
    added = [
        {"id": record_id, "status": str(after[record_id].get("status") or "")}
        for record_id in sorted(set(after) - set(before))
    ]
    updated = [
        {
            "id": record_id,
            "status_before": str(before[record_id].get("status") or ""),
            "status_after": str(after[record_id].get("status") or ""),
        }
        for record_id in sorted(set(after) & set(before))
        if before[record_id] != after[record_id]
    ]
    removed = sorted(set(before) - set(after))
    return added, updated, removed


def _confirmed_changes(
    initial_snapshot: dict[str, list[dict[str, Any]]], events: list[sqlite3.Row]
) -> dict[str, Any]:
    """从旧库写入日志重建每一笔已经确认的修改。"""
    index = _index_records(initial_snapshot)
    items = []
    totals = {"events": 0, "added": 0, "updated": 0, "removed": 0}
    for event in events:
        module = event["module"]
        try:
            after_records = json.loads(event["payload"])
        except (TypeError, json.JSONDecodeError) as error:
            raise MigrationError(f"写入日志 {event['seq']} 的 JSON 无法解析") from error
        after = {_normalise_id(module, record["id"]): record for record in after_records}
        before = index.get(module, {})
        added, updated, removed = _diff_module(before, after)
        index[module] = after
        if not (added or updated or removed):
            continue
        totals["events"] += 1
        totals["added"] += len(added)
        totals["updated"] += len(updated)
        totals["removed"] += len(removed)
        items.append(
            {
                "seq": event["seq"],
                "at": event["captured_at"],
                "module": module,
                "added": added,
                "updated": updated,
                "removed": removed,
            }
        )
    return {**totals, "items": items}


def _journal_events(db: sqlite3.Connection, key: str, after_seq: int) -> list[sqlite3.Row]:
    return list(
        db.execute(
            "SELECT seq, module, payload, captured_at FROM ledger_write_journal "
            "WHERE source_path=? AND seq>? ORDER BY seq",
            (key, after_seq),
        )
    )


def _verify_match(
    legacy: dict[str, list[dict[str, Any]]],
    ledger: dict[str, list[dict[str, Any]]],
    *,
    strict: bool = True,
) -> dict[str, Any]:
    """比对旧库与记录表。

    ``strict=True`` 用于切换瞬间：两边必须逐条完全一致。
    ``strict=False`` 用于切换后复核：旧库存量必须全部保留在记录表里，
    允许记录表多出切换后新写入的记录或已更新的状态。
    """
    modules = sorted(set(legacy) | set(ledger))
    mismatched = []
    for module in modules:
        left = _index_records({module: legacy.get(module, [])})[module]
        right = _index_records({module: ledger.get(module, [])})[module]
        missing = sorted(set(left) - set(right))
        extra = sorted(set(right) - set(left))
        changed = sorted(
            record_id
            for record_id in set(left) & set(right)
            if left[record_id] != right[record_id]
        )
        if missing or (strict and (extra or changed)):
            mismatched.append(
                {"module": module, "missing": missing, "extra": extra, "changed": changed}
            )
    return {
        "legacy_matches_ledger": not mismatched,
        "strict": strict,
        "modules_checked": len(modules),
        "mismatches": mismatched,
        "records_checked": sum(len(records) for records in legacy.values()),
    }


def _build_receipt(
    *,
    migration_id: str,
    key: str,
    state: str,
    started_at: str,
    switched_at: str | None,
    before: dict[str, list[dict[str, Any]]],
    after: dict[str, list[dict[str, Any]]],
    events: list[sqlite3.Row],
    watermark: int,
    verification: dict[str, Any],
) -> dict[str, Any]:
    before_summary = _stock_summary(before)
    after_summary = _stock_summary(after)
    before_modules = {entry["module"]: entry for entry in before_summary["modules"]}
    after_modules = {entry["module"]: entry for entry in after_summary["modules"]}
    stock_rows = []
    for module in sorted(set(before_modules) | set(after_modules)):
        prior = before_modules.get(module, {"count": 0, "digest": ""})
        final = after_modules.get(module, {"count": 0, "digest": ""})
        before_pairs = {
            (_normalise_id(module, r["id"]), str(r.get("status") or ""))
            for r in before.get(module, [])
        }
        after_pairs = {
            (_normalise_id(module, r["id"]), str(r.get("status") or ""))
            for r in after.get(module, [])
        }
        stock_rows.append(
            {
                "module": module,
                "before": prior["count"],
                "after": final["count"],
                "before_digest": prior["digest"],
                "after_digest": final["digest"],
                # 切换回执的核对口径：旧库存量的 (id, status) 全部在新表里，
                # 允许复制期间新增记录或发生已记入日志的状态变更。
                "ids_preserved": {i for i, _ in before_pairs} <= {i for i, _ in after_pairs},
                "statuses_preserved": len(before_pairs & after_pairs),
                "statuses_changed": len(before_pairs - after_pairs),
            }
        )
    receipt: dict[str, Any] = {
        "receipt_version": 1,
        "migration_id": migration_id,
        "source_path": key,
        "state": state,
        "started_at": started_at,
        "switched_at": switched_at,
        "stock": {
            "total_before": before_summary["total"],
            "total_after": after_summary["total"],
            "modules": stock_rows,
        },
        "confirmed_changes": _confirmed_changes(before, events),
        "journal": {
            "watermark": watermark,
            "last_seq": events[-1]["seq"] if events else watermark,
            "events": len(events),
        },
        "verification": verification,
    }
    canonical = json.dumps(
        receipt, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )
    receipt["receipt_digest"] = hashlib.sha256(canonical.encode()).hexdigest()
    return receipt


def migrate(
    path: str | os.PathLike[str] | None = None,
    *,
    cutover: bool = True,
    copy_hook: Callable[[str, dict[str, Any]], None] | None = None,
    fault_hook: Callable[[str], None] | None = None,
) -> dict[str, Any]:
    """在旧库文件内执行迁移；``cutover=True`` 时提交切换并返回回执。

    ``copy_hook`` / ``fault_hook`` 仅用于演练与测试：前者在每复制一条记录后
    调用，便于制造复制期间的并发写入；后者在指定阶段抛出异常，用来验证
    “回执生效前中断”后能恢复。业务代码不需要传入。
    """
    if path is None:
        path = os.environ.get("WORKBENCH_DB", "runtime/workbench.sqlite3")
    key = source_key(path)
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    with closing(connect(path)) as db:
        ensure_schema(db)

        if not db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='modules'"
        ).fetchone():
            raise MigrationError("旧库没有 modules 表，无法确认存量，拒绝切换")

        row = db.execute(
            "SELECT * FROM ledger_migrations WHERE source_path=?", (key,)
        ).fetchone()
        if row and row["state"] == "switched":
            if row["receipt_json"]:
                return json.loads(row["receipt_json"])
            raise MigrationError("台账已切换但回执缺失，请人工核对")

        # 1. 冻结初始快照与日志水位。触发器和快照在同一个写事务里安装，
        #    因此不存在“快照之后、触发器之前”的写入缝隙。
        db.execute("BEGIN IMMEDIATE")
        try:
            if row is None:
                migration_id = hashlib.sha256(
                    f"{key}|{now()}|{os.getpid()}".encode()
                ).hexdigest()[:24]
                started_at = now()
                initial_snapshot = read_legacy_modules(db)
                db.execute(
                    "DELETE FROM ledger_write_journal WHERE source_path=?", (key,)
                )
                watermark = db.execute(
                    "SELECT COALESCE(MAX(seq), 0) FROM ledger_write_journal"
                ).fetchone()[0]
                db.execute(
                    "INSERT INTO ledger_migrations"
                    "(source_path, migration_id, state, started_at, "
                    "journal_watermark, snapshot_json, receipt_json) "
                    "VALUES (?,?,?,?,?,?,NULL)",
                    (
                        key,
                        migration_id,
                        "copying",
                        started_at,
                        watermark,
                        json.dumps(initial_snapshot, ensure_ascii=False),
                    ),
                )
            else:
                migration_id = row["migration_id"]
                started_at = row["started_at"]
                watermark = int(row["journal_watermark"])
                try:
                    initial_snapshot = json.loads(row["snapshot_json"])
                except json.JSONDecodeError as error:
                    raise MigrationError("首次快照损坏，无法生成核对回执") from error
                db.execute(
                    "UPDATE ledger_migrations SET state='copying' WHERE source_path=?",
                    (key,),
                )
            set_control(db, CONTROL_SOURCE, key)
            set_control(db, CONTROL_STATE, "copying")
            # 恢复时从当前旧库重新复制；日志仍按首次水位重放，幂等。
            copy_snapshot = read_legacy_modules(db)
            db.execute("COMMIT")
        except Exception:
            db.execute("ROLLBACK")
            raise

        # 2. 分批复制，期间允许旧库继续提交（写入由触发器记日志）。
        for module in sorted(copy_snapshot):
            records = copy_snapshot[module]
            for record in records:
                if copy_hook is not None:
                    copy_hook(module, record)
            db.execute("BEGIN IMMEDIATE")
            try:
                apply_module(db, module, records)
                db.execute("COMMIT")
            except Exception:
                db.execute("ROLLBACK")
                raise
        if fault_hook is not None:
            fault_hook("copied")

        # 3. 切换：重放日志、逐模块核对、原子写入回执。
        db.execute("BEGIN IMMEDIATE")
        try:
            events = _journal_events(db, key, watermark)
            for event in events:
                apply_module(db, event["module"], json.loads(event["payload"]))
            legacy_now = read_legacy_modules(db)
            ledger_now = read_ledger_modules(db)
            verification = _verify_match(legacy_now, ledger_now)
            if not verification["legacy_matches_ledger"]:
                raise MigrationError(
                    "迁移核对失败，旧库与新表不一致："
                    + json.dumps(verification["mismatches"], ensure_ascii=False)
                )
            receipt = _build_receipt(
                migration_id=migration_id,
                key=key,
                state="switched" if cutover else "copying",
                started_at=started_at,
                switched_at=now() if cutover else None,
                before=initial_snapshot,
                after=ledger_now,
                events=events,
                watermark=watermark,
                verification=verification,
            )
            if not cutover:
                # 演练模式：回执只用于核对，不生效，读路径保持旧库。
                db.execute("ROLLBACK")
                return receipt
            if fault_hook is not None:
                # 回执尚未提交：旧库仍可写，日志仍在记录，下次启动会续跑。
                fault_hook("before_receipt_commit")
            db.execute(
                "UPDATE ledger_migrations SET state='switched', switched_at=?, "
                "journal_watermark=?, receipt_json=? WHERE source_path=?",
                (
                    receipt["switched_at"],
                    watermark,
                    json.dumps(receipt, ensure_ascii=False, separators=(",", ":")),
                    key,
                ),
            )
            set_control(db, CONTROL_STATE, "switched")
            db.execute("COMMIT")
            return receipt
        except Exception:
            db.execute("ROLLBACK")
            raise


def status(path: str | os.PathLike[str] | None = None) -> dict[str, Any]:
    """返回当前读路径和迁移进度；旧库尚未迁移时 state=legacy。"""
    if path is None:
        path = os.environ.get("WORKBENCH_DB", "runtime/workbench.sqlite3")
    key = source_key(path)
    if not Path(path).exists():
        return {
            "state": "legacy",
            "source_path": key,
            "records": 0,
            "migration": None,
            "receipt": None,
        }
    with closing(connect(path)) as db:
        state = control_state(db)
        try:
            row = db.execute(
                "SELECT * FROM ledger_migrations WHERE source_path=?", (key,)
            ).fetchone()
        except sqlite3.OperationalError:
            # 旧库还没有台账表：确认它是旧格式。
            state = "legacy"
            row = None
        records = 0
        try:
            records = db.execute("SELECT COUNT(*) FROM ledger_records").fetchone()[0]
        except sqlite3.OperationalError:
            pass
        return {
            "state": state,
            "source_path": key,
            "records": records,
            "migration": (
                {
                    "migration_id": row["migration_id"],
                    "state": row["state"],
                    "started_at": row["started_at"],
                    "switched_at": row["switched_at"],
                    "journal_watermark": row["journal_watermark"],
                }
                if row
                else None
            ),
            "receipt": json.loads(row["receipt_json"]) if row and row["receipt_json"] else None,
        }


def receipt(path: str | os.PathLike[str] | None = None) -> dict[str, Any] | None:
    """返回已经生效的切换回执；尚未切换时返回 None。"""
    return status(path).get("receipt")


def resume_if_needed(path: str | os.PathLike[str] | None = None) -> dict[str, Any] | None:
    """服务启动时调用：上次在回执生效前中断，则继续重放并完成切换。"""
    if status(path)["state"] == "copying":
        return migrate(path, cutover=True)
    return None


def verify(path: str | os.PathLike[str] | None = None) -> dict[str, Any]:
    """重新比对旧库与记录表（只读），供部署后复核。"""
    if path is None:
        path = os.environ.get("WORKBENCH_DB", "runtime/workbench.sqlite3")
    with closing(connect(path)) as db:
        if not is_switched(db):
            raise MigrationError("台账尚未切换，无法核对")
        return _verify_match(read_legacy_modules(db), read_ledger_modules(db), strict=False)
