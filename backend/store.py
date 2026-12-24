import asyncio
import json
import sqlite3
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class EventBus:
    """Thread-safe pub/sub bus bridging worker threads to FastAPI SSE streams."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._subscribers: list[tuple[asyncio.AbstractEventLoop, asyncio.Queue[dict[str, Any]]]] = []

    def subscribe(self, loop: asyncio.AbstractEventLoop) -> asyncio.Queue[dict[str, Any]]:
        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=250)
        with self._lock:
            self._subscribers.append((loop, q))
        return q

    def unsubscribe(self, q: asyncio.Queue[dict[str, Any]]) -> None:
        with self._lock:
            self._subscribers = [(loop, sub) for loop, sub in self._subscribers if sub is not q]

    def publish(self, event: dict[str, Any]) -> None:
        with self._lock:
            targets = list(self._subscribers)
        for loop, q in targets:
            if loop.is_closed():
                continue

            def _push(queue: asyncio.Queue[dict[str, Any]] = q, payload: dict[str, Any] = event) -> None:
                if queue.full():
                    try:
                        queue.get_nowait()
                    except asyncio.QueueEmpty:
                        pass
                try:
                    queue.put_nowait(payload)
                except asyncio.QueueFull:
                    pass

            try:
                loop.call_soon_threadsafe(_push)
            except RuntimeError:
                pass


class PipelineStore:
    """SQLite-backed state store for jobs, step timelines, and extraction logs."""

    def __init__(self, db_path: Path) -> None:
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self.db_path = db_path
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS jobs (
                    job_id TEXT PRIMARY KEY,
                    source_file TEXT NOT NULL,
                    source_path TEXT NOT NULL,
                    file_fingerprint TEXT NOT NULL,
                    status TEXT NOT NULL,
                    current_step TEXT NOT NULL,
                    invoice_numbers TEXT NOT NULL DEFAULT '[]',
                    renamed_file TEXT,
                    output_path TEXT,
                    epicoms_status TEXT NOT NULL DEFAULT 'PENDING',
                    epicoms_reference TEXT,
                    error_type TEXT NOT NULL DEFAULT '',
                    error_message TEXT NOT NULL DEFAULT '',
                    manual_override INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_jobs_fingerprint ON jobs(file_fingerprint);
                CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs(status);

                CREATE TABLE IF NOT EXISTS job_steps (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    job_id TEXT NOT NULL,
                    step TEXT NOT NULL,
                    status TEXT NOT NULL,
                    message TEXT NOT NULL,
                    metadata TEXT NOT NULL DEFAULT '{}',
                    duration_ms INTEGER,
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_steps_job_id ON job_steps(job_id);

                CREATE TABLE IF NOT EXISTS extraction_logs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    job_id TEXT,
                    source_file TEXT,
                    step TEXT NOT NULL,
                    level TEXT NOT NULL,
                    message TEXT NOT NULL,
                    details TEXT NOT NULL DEFAULT '{}',
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_logs_job_id ON extraction_logs(job_id);
                """
            )
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def has_fingerprint(self, fingerprint: str) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM jobs WHERE file_fingerprint = ? LIMIT 1", (fingerprint,)
            ).fetchone()
            return row is not None

    def create_job(self, source_file: str, source_path: str, fingerprint: str) -> dict[str, Any]:
        now = utc_now()
        job_id = uuid.uuid4().hex[:12]
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO jobs (
                    job_id, source_file, source_path, file_fingerprint,
                    status, current_step, created_at, updated_at
                ) VALUES (?, ?, ?, ?, 'QUEUED', 'FILE_DETECTED', ?, ?)
                """,
                (job_id, source_file, source_path, fingerprint, now, now),
            )
            self._conn.commit()
        return self.get_job(job_id)  # type: ignore[return-value]

    def update_job(self, job_id: str, **fields: Any) -> dict[str, Any] | None:
        if not fields:
            return self.get_job(job_id)
        payload = dict(fields)
        if "invoice_numbers" in payload and not isinstance(payload["invoice_numbers"], str):
            payload["invoice_numbers"] = json.dumps(payload["invoice_numbers"])
        payload["updated_at"] = utc_now()

        cols = ", ".join(f"{k} = ?" for k in payload)
        values = list(payload.values()) + [job_id]
        with self._lock:
            self._conn.execute(f"UPDATE jobs SET {cols} WHERE job_id = ?", values)
            self._conn.commit()
        return self.get_job(job_id)

    def add_step(
        self,
        job_id: str,
        step: str,
        status: str,
        message: str,
        metadata: dict[str, Any] | None = None,
        duration_ms: int | None = None,
    ) -> dict[str, Any]:
        now = utc_now()
        meta_json = json.dumps(metadata or {})
        with self._lock:
            cur = self._conn.execute(
                """
                INSERT INTO job_steps (job_id, step, status, message, metadata, duration_ms, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (job_id, step, status, message, meta_json, duration_ms, now),
            )
            self._conn.commit()
            step_id = cur.lastrowid
        return {
            "id": step_id,
            "job_id": job_id,
            "step": step,
            "status": status,
            "message": message,
            "metadata": metadata or {},
            "duration_ms": duration_ms,
            "created_at": now,
        }

    def add_log(
        self,
        step: str,
        level: str,
        message: str,
        job_id: str | None = None,
        source_file: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        now = utc_now()
        details_json = json.dumps(details or {})
        with self._lock:
            cur = self._conn.execute(
                """
                INSERT INTO extraction_logs (job_id, source_file, step, level, message, details, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (job_id, source_file, step, level, message, details_json, now),
            )
            self._conn.commit()
            log_id = cur.lastrowid
        return {
            "id": log_id,
            "job_id": job_id,
            "source_file": source_file,
            "step": step,
            "level": level,
            "message": message,
            "details": details or {},
            "created_at": now,
        }

    @staticmethod
    def _deserialize_job(row: sqlite3.Row) -> dict[str, Any]:
        data = dict(row)
        data["invoice_numbers"] = json.loads(data["invoice_numbers"] or "[]")
        data["manual_override"] = bool(data["manual_override"])
        return data

    def get_job(self, job_id: str, include_steps: bool = False) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
            if not row:
                return None
            job = self._deserialize_job(row)
            if include_steps:
                step_rows = self._conn.execute(
                    "SELECT * FROM job_steps WHERE job_id = ? ORDER BY id ASC", (job_id,)
                ).fetchall()
                job["steps"] = [
                    {**dict(s), "metadata": json.loads(s["metadata"] or "{}")} for s in step_rows
                ]
            return job

    def list_jobs(
        self,
        status: str | None = None,
        step: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if status:
            clauses.append("status = ?")
            params.append(status.upper())
        if step:
            clauses.append("current_step = ?")
            params.append(step.upper())
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        query = f"SELECT * FROM jobs {where} ORDER BY created_at DESC LIMIT ? OFFSET ?"
        params.extend([limit, offset])
        with self._lock:
            rows = self._conn.execute(query, params).fetchall()
            return [self._deserialize_job(r) for r in rows]

    def list_logs(
        self,
        job_id: str | None = None,
        level: str | None = None,
        step: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if job_id:
            clauses.append("job_id = ?")
            params.append(job_id)
        if level:
            clauses.append("level = ?")
            params.append(level.upper())
        if step:
            clauses.append("step = ?")
            params.append(step.upper())
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        query = f"SELECT * FROM extraction_logs {where} ORDER BY id DESC LIMIT ?"
        params.append(limit)
        with self._lock:
            rows = self._conn.execute(query, params).fetchall()
            return [{**dict(r), "details": json.loads(r["details"] or "{}")} for r in rows]

    def get_summary_counts(self) -> dict[str, Any]:
        with self._lock:
            status_rows = self._conn.execute(
                "SELECT status, COUNT(*) AS cnt FROM jobs GROUP BY status"
            ).fetchall()
            step_rows = self._conn.execute(
                "SELECT current_step, COUNT(*) AS cnt FROM jobs GROUP BY current_step"
            ).fetchall()
            epicoms_rows = self._conn.execute(
                "SELECT epicoms_status, COUNT(*) AS cnt FROM jobs GROUP BY epicoms_status"
            ).fetchall()
            manual_count = self._conn.execute(
                "SELECT COUNT(*) AS cnt FROM jobs WHERE manual_override = 1"
            ).fetchone()["cnt"]
            active_rows = self._conn.execute(
                "SELECT job_id, source_file, current_step, updated_at FROM jobs WHERE status = 'RUNNING' ORDER BY updated_at ASC"
            ).fetchall()

        by_status = {r["status"]: r["cnt"] for r in status_rows}
        by_step = {r["current_step"]: r["cnt"] for r in step_rows}
        by_epicoms = {r["epicoms_status"]: r["cnt"] for r in epicoms_rows}
        total = sum(by_status.values())
        return {
            "total": total,
            "by_status": by_status,
            "by_step": by_step,
            "by_epicoms": by_epicoms,
            "manual_overrides": manual_count,
            "active_jobs": [dict(r) for r in active_rows],
        }
