"""Durable module records.

Before the ledger switch each module is one JSON row in ``modules``. After the
switch every record lives in ``ledger_records`` and is addressed by
``(module, id)``. Reads pick one side for the whole snapshot so a reviewer never
sees one module already switched and another still on the old copy.

A write transaction holds its snapshot through validation, exactly as before.
"""

from __future__ import annotations

from contextlib import closing, contextmanager
from contextvars import ContextVar
import json
import os
from pathlib import Path
import sqlite3
from typing import Any, Iterator

from app import ledger_migration
from app.seed import SEED_ROWS


class Store:
    def __init__(self):
        self.active = ContextVar("workbench_transaction", default=None)
        self.reading = ContextVar("workbench_snapshot", default=None)
        self._bootstrapped_from: str | None = None
        self._bootstrap()

    @property
    def path(self) -> Path:
        """解析当前运行库；测试与演练可随时切换 WORKBENCH_DB。"""
        path = Path(os.environ.get("WORKBENCH_DB", "runtime/workbench.sqlite3"))
        if self._bootstrapped_from != str(path):
            path.parent.mkdir(parents=True, exist_ok=True)
            self._bootstrap(path)
        return path

    # -- setup ---------------------------------------------------------------
    def _bootstrap(self, path: Path | None = None) -> None:
        path = path or Path(
            os.environ.get("WORKBENCH_DB", "runtime/workbench.sqlite3")
        )
        path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(path, timeout=10)) as db:
            # WAL lets a reviewer keep one read snapshot while the switch commits;
            # otherwise an open reader would block the cutover on a rollback journal.
            db.execute("PRAGMA journal_mode=WAL")
            if ledger_migration.control_state(db) in ("switched", "copying"):
                # Already migrated, or a switch is mid-flight: never re-seed or
                # rewrite the legacy rows; the ledger/journal is authoritative.
                self._bootstrapped_from = str(path)
                return
            with db:
                db.execute(
                    "CREATE TABLE IF NOT EXISTS modules (name TEXT PRIMARY KEY, records TEXT NOT NULL)"
                )
                db.executemany(
                    "INSERT OR IGNORE INTO modules VALUES (?,?)",
                    [
                        (name, json.dumps(rows, ensure_ascii=False))
                        for name, rows in SEED_ROWS.items()
                    ],
                )
        self._bootstrapped_from = str(path)

    def connect(self) -> sqlite3.Connection:
        db = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA busy_timeout=10000")
        return db

    # -- mode ----------------------------------------------------------------
    def mode(self) -> str:
        """Return ``legacy`` before the switch, the migration state otherwise."""
        with closing(self.connect()) as db:
            return ledger_migration.control_state(db)

    # -- snapshots -----------------------------------------------------------
    @contextmanager
    def read_snapshot(self) -> Iterator[None]:
        """Hold one read snapshot for every ``rows()`` call in this scope."""
        if self.reading.get() is not None:
            yield
            return
        db = self.connect()
        try:
            db.execute("BEGIN")
            state = ledger_migration.control_state(db)
            token = self.reading.set((db, state))
            try:
                yield
            finally:
                self.reading.reset(token)
            db.execute("COMMIT")
        finally:
            db.close()

    @contextmanager
    def edit(self, module: str) -> Iterator[None]:
        db = self.connect()
        try:
            db.execute("BEGIN IMMEDIATE")
            state = ledger_migration.control_state(db)
            if state == "switched":
                records = ledger_migration.read_module(db, module)
            else:
                records = ledger_migration.read_legacy_module(db, module)
            token = self.active.set((db, module, records, state))
            try:
                yield
                records = self.active.get()[2]
                if state == "switched":
                    ledger_migration.apply_module(db, module, records)
                else:
                    db.execute(
                        "UPDATE modules SET records=? WHERE name=?",
                        (json.dumps(records, ensure_ascii=False), module),
                    )
                db.execute("COMMIT")
            except Exception:
                db.execute("ROLLBACK")
                raise
            finally:
                self.active.reset(token)
        finally:
            db.close()

    # -- reads ---------------------------------------------------------------
    @staticmethod
    def _read_rows(
        db: sqlite3.Connection, state: str, module: str
    ) -> list[dict[str, Any]]:
        if state == "switched":
            return ledger_migration.read_module(db, module)
        return ledger_migration.read_legacy_module(db, module)

    def module_names(self) -> list[str]:
        active = self.active.get()
        if active is not None:
            db, state = active[0], active[3]
        else:
            reading = self.reading.get()
            if reading is not None:
                db, state = reading
            else:
                with closing(self.connect()) as connection:
                    db = connection
                    db.execute("BEGIN")
                    try:
                        state = ledger_migration.control_state(db)
                        return self._names(db, state)
                    finally:
                        db.execute("COMMIT")
        return self._names(db, state)

    @staticmethod
    def _names(db: sqlite3.Connection, state: str) -> list[str]:
        if state == "switched":
            return [
                row[0]
                for row in db.execute("SELECT module FROM ledger_modules ORDER BY module")
            ]
        names = [row[0] for row in db.execute("SELECT name FROM modules ORDER BY name")]
        return names or sorted(SEED_ROWS)

    def rows(self, module: str) -> list[dict[str, Any]]:
        active = self.active.get()
        if active is not None:
            db, current, records, state = active
            if module == current:
                return records
            return self._read_rows(db, state, module)

        current = self.reading.get()
        if current is not None:
            db, state = current
            return self._read_rows(db, state, module)

        # Standalone read: one snapshot, one side of the switch.
        with closing(self.connect()) as db:
            db.execute("BEGIN")
            try:
                state = ledger_migration.control_state(db)
                return self._read_rows(db, state, module)
            finally:
                db.execute("COMMIT")

    def find(self, module: str, entry_id: int) -> dict[str, Any] | None:
        return next(
            (row for row in self.rows(module) if int(row["id"]) == int(entry_id)),
            None,
        )

    def overview(self) -> dict[str, Any]:
        with self.read_snapshot():
            modules = []
            for name in self.module_names():
                rows = self.rows(name)
                modules.append(
                    dict(
                        name=name,
                        created=len(rows),
                        pending=sum(bool(r.get("pending")) for r in rows),
                        abnormal=sum(bool(r.get("abnormal")) for r in rows),
                    )
                )
        cards = [{"label": "业务模块", "value": len(modules)}]
        for field, label in [
            ("created", "记录总数"),
            ("pending", "待处理"),
            ("abnormal", "异常量"),
        ]:
            cards.append({"label": label, "value": sum(row[field] for row in modules)})
        return {"cards": cards, "modules": modules}

    # -- lifecycle -----------------------------------------------------------
    def startup(self) -> dict[str, Any] | None:
        """Resume an interrupted switch before serving traffic."""
        return ledger_migration.resume_if_needed(self.path)


store = Store()
