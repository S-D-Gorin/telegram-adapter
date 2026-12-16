"""Independent durable media work, committed with events/operations before ACK."""

import json
from datetime import UTC, datetime

from app.telegram.media import extract_media


class MediaStorage:
    @staticmethod
    def _create_media_schema(connection):
        connection.execute("""CREATE TABLE IF NOT EXISTS media_transfers (
            id TEXT PRIMARY KEY, direction TEXT NOT NULL, source_id TEXT NOT NULL,
            payload TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending',
            ready INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0,
            next_attempt REAL NOT NULL DEFAULT 0, created_at REAL NOT NULL,
            finished_at REAL, last_error TEXT NOT NULL DEFAULT ''
        )""")
        connection.execute(
            "CREATE INDEX IF NOT EXISTS media_due_idx ON media_transfers(status, ready, next_attempt)"
        )
        connection.execute(
            "CREATE INDEX IF NOT EXISTS media_finished_idx ON media_transfers(finished_at)"
        )
        connection.execute(
            "UPDATE media_transfers SET status='pending' WHERE status='fetching'"
        )

    def _enqueue_inbound_media(self, connection, event):
        update = event.envelope.get("payload", {})
        for field in (
            "message",
            "edited_message",
            "channel_post",
            "edited_channel_post",
        ):
            data = update.get(field)
            if not isinstance(data, dict):
                continue
            part = extract_media(data)
            if part:
                payload = {**part, "update_id": event.telegram_update_id}
                connection.execute(
                    """INSERT OR IGNORE INTO media_transfers
                    (id,direction,source_id,payload,created_at) VALUES (?,'inbound',?,?,?)""",
                    (
                        f"in:{event.event_id}:{part['key']}",
                        event.event_id,
                        json.dumps(payload),
                        event.received_at,
                    ),
                )

    def _enqueue_outbound_media(self, connection, operation):
        if operation.operation_type == "send_file":
            import time

            connection.execute(
                """INSERT OR IGNORE INTO media_transfers
                (id,direction,source_id,payload,created_at,ready) VALUES (?,'outbound',?,?,?,1)""",
                (
                    f"out:{operation.operation_id}",
                    operation.operation_id,
                    json.dumps(operation.payload),
                    time.time(),
                ),
            )

    async def claim_media(self, now):
        return await self._run(self._claim_media_sync, now)

    def _claim_media_sync(self, now):
        connection = self._require_connection()
        connection.execute(
            "DELETE FROM media_transfers WHERE finished_at < ?", (now - 172800,)
        )
        connection.execute(
            """UPDATE media_transfers SET status='failed',finished_at=?,last_error='source_unavailable'
            WHERE ready=0 AND status='pending' AND source_id NOT IN
            (SELECT event_id FROM platform_events WHERE status IN ('pending','delivered'))""",
            (now,),
        )
        row = connection.execute(
            """SELECT id,direction,source_id,payload,attempts,created_at
            FROM media_transfers WHERE status='pending' AND ready=1 AND next_attempt<=?
            ORDER BY created_at LIMIT 1""",
            (now,),
        ).fetchone()
        if row:
            connection.execute(
                "UPDATE media_transfers SET status='fetching',attempts=attempts+1 WHERE id=?",
                (row[0],),
            )
        connection.commit()
        if row:
            return {
                "id": row[0],
                "direction": row[1],
                "source_id": row[2],
                "payload": json.loads(row[3]),
                "attempts": row[4] + 1,
                "created_at": row[5],
            }

    async def finish_media(self, job_id, status, now, error="", retry_at=0):
        await self._run(self._finish_media_sync, job_id, status, now, error, retry_at)

    def _finish_media_sync(self, job_id, status, now, error, retry_at):
        connection = self._require_connection()
        connection.execute(
            """UPDATE media_transfers SET status=?,last_error=?,next_attempt=?,finished_at=?
            WHERE id=?""",
            (status, error, retry_at, None if status == "pending" else now, job_id),
        )
        connection.execute(
            "DELETE FROM media_transfers WHERE finished_at < ?", (now - 172800,)
        )
        connection.commit()

    async def begin_file_send(self, operation_id):
        return await self._run(self._begin_file_send_sync, operation_id)

    def _begin_file_send_sync(self, operation_id):
        connection = self._require_connection()
        changed = connection.execute(
            """UPDATE platform_operations SET status='executing',
            execution_started_at=?, attempt_count=attempt_count+1
            WHERE operation_id=? AND status='received'""",
            (datetime.now(UTC).isoformat(), operation_id),
        ).rowcount
        connection.commit()
        return bool(changed)

    async def mark_file_send_unknown(self, operation_id):
        await self._run(self._mark_file_send_unknown_sync, operation_id)

    def _mark_file_send_unknown_sync(self, operation_id):
        connection = self._require_connection()
        connection.execute(
            "UPDATE platform_operations SET status='execution_unknown' WHERE operation_id=? AND status='executing'",
            (operation_id,),
        )
        connection.commit()

    async def defer_media_failure(self, job_id, code, retry_at):
        await self._run(self._defer_media_failure_sync, job_id, code, retry_at)

    def _defer_media_failure_sync(self, job_id, code, retry_at):
        connection = self._require_connection()
        row = connection.execute(
            "SELECT payload FROM media_transfers WHERE id=?", (job_id,)
        ).fetchone()
        payload = json.loads(row[0])
        payload["terminal_error"] = code
        connection.execute(
            "UPDATE media_transfers SET payload=?,status='pending',next_attempt=? WHERE id=?",
            (json.dumps(payload), retry_at, job_id),
        )
        connection.commit()
