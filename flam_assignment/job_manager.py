import sqlite3
import json
from datetime import datetime
import uuid
from typing import Optional, List, Dict, Any

DB_PATH = "storage.db"

def now_iso():
    return datetime.utcnow().isoformat() + "Z"

class JobManager:
    def __init__(self, db_path: str = DB_PATH):
        self.db_path = db_path
        self._init_db()

    def _connect(self):
        conn = sqlite3.connect(self.db_path, timeout=30, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self):
        conn = self._connect()
        cur = conn.cursor()
        # jobs table
        cur.execute("""
        CREATE TABLE IF NOT EXISTS jobs (
            id TEXT PRIMARY KEY,
            command TEXT NOT NULL,
            state TEXT NOT NULL,
            attempts INTEGER NOT NULL,
            max_retries INTEGER NOT NULL,
            created_at TEXT,
            updated_at TEXT,
            last_error TEXT
        )
        """)
        # config table
        cur.execute("""
        CREATE TABLE IF NOT EXISTS config (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        )
        """)
        # control table for worker stop flags
        cur.execute("""
        CREATE TABLE IF NOT EXISTS control (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        )
        """)
        conn.commit()
        # set defaults if not present
        self._ensure_default("max_retries", "3")
        self._ensure_default("backoff_base", "2")
        self._ensure_default("workers_should_stop", "0")
        conn.close()

    def _ensure_default(self, key: str, default_value: str):
        conn = self._connect()
        cur = conn.cursor()
        cur.execute("INSERT OR IGNORE INTO config(key, value) VALUES (?, ?)", (key, default_value))
        conn.commit()
        conn.close()

    # Config management
    def set_config(self, key: str, value: str):
        conn = self._connect()
        cur = conn.cursor()
        cur.execute("INSERT OR REPLACE INTO config(key, value) VALUES (?, ?)", (key, str(value)))
        conn.commit()
        conn.close()

    def get_config(self, key: str, default: Optional[str] = None) -> Optional[str]:
        conn = self._connect()
        cur = conn.cursor()
        cur.execute("SELECT value FROM config WHERE key = ?", (key,))
        row = cur.fetchone()
        conn.close()
        return row["value"] if row else default

    # Control flags for worker stop
    def set_control(self, key: str, value: str):
        conn = self._connect()
        cur = conn.cursor()
        cur.execute("INSERT OR REPLACE INTO control(key, value) VALUES (?, ?)", (key, str(value)))
        conn.commit()
        conn.close()

    def get_control(self, key: str, default: str = "0") -> str:
        conn = self._connect()
        cur = conn.cursor()
        cur.execute("SELECT value FROM control WHERE key = ?", (key,))
        row = cur.fetchone()
        conn.close()
        return row["value"] if row else default

    # Enqueue jobs
    def enqueue(self, job_data: Dict[str, Any]):
        job_id = job_data.get("id") or str(uuid.uuid4())
        command = job_data.get("command")
        max_retries = int(job_data.get("max_retries", self.get_config("max_retries", "3")))
        now = now_iso()
        conn = self._connect()
        cur = conn.cursor()
        cur.execute("""
            INSERT INTO jobs(id, command, state, attempts, max_retries, created_at, updated_at, last_error)
            VALUES (?, ?, 'pending', 0, ?, ?, ?, NULL)
        """, (job_id, command, max_retries, now, now))
        conn.commit()
        conn.close()
        return job_id

    def update_job_state(self, job_id: str, state: str, attempts: Optional[int] = None, last_error: Optional[str] = None):
        conn = self._connect()
        cur = conn.cursor()
        updates = "state = ?, updated_at = ?"
        params = []
        params.append(state)
        params.append(now_iso())
        if attempts is not None:
            updates += ", attempts = ?"
            params.append(attempts)
        if last_error is not None:
            updates += ", last_error = ?"
            params.append(last_error)
        params.append(job_id)
        cur.execute(f"UPDATE jobs SET {updates} WHERE id = ?", tuple(params))
        conn.commit()
        conn.close()

    def get_job(self, job_id: str) -> Optional[Dict[str, Any]]:
        conn = self._connect()
        cur = conn.cursor()
        cur.execute("SELECT * FROM jobs WHERE id = ?", (job_id,))
        row = cur.fetchone()
        conn.close()
        return dict(row) if row else None

    # ✅ NEW FUNCTION ADDED HERE
    def get_job_status(self, job_id: str) -> str:
        """Return the current status (state) of a given job."""
        job = self.get_job(job_id)
        if job:
            return job["state"]
        else:
            return "Job ID not found"

    def list_jobs(self, state: Optional[str] = None) -> List[Dict[str, Any]]:
        conn = self._connect()
        cur = conn.cursor()
        if state:
            cur.execute("SELECT * FROM jobs WHERE state = ? ORDER BY created_at DESC", (state,))
        else:
            cur.execute("SELECT * FROM jobs ORDER BY created_at DESC")
        rows = cur.fetchall()
        conn.close()
        return [dict(r) for r in rows]

    # Lock and fetch single pending job atomically
    def fetch_and_lock_pending(self) -> Optional[Dict[str, Any]]:
        """
        Atomically pick one pending job and mark it processing.
        Uses SQLite transaction to avoid race conditions.
        """
        conn = self._connect()
        cur = conn.cursor()
        try:
            cur.execute("BEGIN IMMEDIATE")
            cur.execute("SELECT id FROM jobs WHERE state = 'pending' ORDER BY created_at LIMIT 1")
            row = cur.fetchone()
            if not row:
                conn.commit()
                return None
            job_id = row["id"]
            # mark as processing only if still pending
            cur.execute("UPDATE jobs SET state = 'processing', updated_at = ? WHERE id = ? AND state = 'pending'", (now_iso(), job_id))
            if cur.rowcount == 0:
                # someone else took it
                conn.commit()
                return None
            cur.execute("SELECT * FROM jobs WHERE id = ?", (job_id,))
            job_row = cur.fetchone()
            conn.commit()
            return dict(job_row)
        except sqlite3.OperationalError:
            # DB busy or locking issue
            try:
                conn.rollback()
            except:
                pass
            return None
        finally:
            conn.close()

    def move_to_dead(self, job_id: str, last_error: Optional[str] = None):
        # mark job as dead
        self.update_job_state(job_id, "dead", last_error=last_error)

    def reset_job_to_pending(self, job_id: str):
        # set job back to pending (useful for DLQ retry)
        conn = self._connect()
        cur = conn.cursor()
        cur.execute("UPDATE jobs SET state='pending', updated_at = ?, attempts = 0, last_error = NULL WHERE id = ?", (now_iso(), job_id))
        conn.commit()
        conn.close()

    def delete_job(self, job_id: str):
        conn = self._connect()
        cur = conn.cursor()
        cur.execute("DELETE FROM jobs WHERE id = ?", (job_id,))
        conn.commit()
        conn.close()

    def get_status_summary(self) -> Dict[str, int]:
        conn = self._connect()
        cur = conn.cursor()
        cur.execute("""
            SELECT state, COUNT(*) as cnt FROM jobs GROUP BY state
        """)
        rows = cur.fetchall()
        conn.close()
        summary = {r["state"]: r["cnt"] for r in rows}
        return summary
    def get_job_result(self, job_id):
        conn = self._connect()
        cur = conn.cursor()
        cur.execute("SELECT result FROM jobs WHERE id = ?", (job_id,))
        row = cur.fetchone()
        conn.close()
        if row:
            return row["result"]
        return None
    def update_job_result(self, job_id: str, result: str):
        """Update the result of a job."""
        conn = self._connect()
        cur = conn.cursor()
        cur.execute(""" 
            UPDATE jobs 
            SET result = ? 
            WHERE id = ? 
        """, (result, job_id))
        conn.commit()
        conn.close()



