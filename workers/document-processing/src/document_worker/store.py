from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid4

import psycopg

from .errors import LeaseLost
from .events import IngestionEvent
from .processing import simhash_bits


@dataclass(frozen=True)
class JobLease:
    job_id: UUID
    attempt: int
    token: UUID


class PostgresStore:
    def __init__(self, conninfo: str, simhash_distance: int):
        self._conninfo = conninfo
        self._simhash_distance = simhash_distance

    def has_receipt(self, consumer_group: str, event_id: UUID) -> bool:
        with psycopg.connect(self._conninfo) as connection:
            row = connection.execute(
                "SELECT EXISTS (SELECT 1 FROM consumer_receipts "
                "WHERE consumer_group = %s AND event_id = %s)",
                (consumer_group, event_id),
            ).fetchone()
        return bool(row[0])

    def pipeline_paused(self) -> bool:
        with psycopg.connect(self._conninfo) as connection:
            row = connection.execute(
                "SELECT paused FROM pipeline_control WHERE singleton = true"
            ).fetchone()
        return bool(row[0]) if row is not None else False

    def job_state(self, job_id: UUID) -> str | None:
        with psycopg.connect(self._conninfo) as connection:
            row = connection.execute(
                "SELECT state FROM ingestion_jobs WHERE id = %s", (job_id,)
            ).fetchone()
        return None if row is None else str(row[0])

    def claim_job(
        self, job_id: UUID, owner: str, lease_seconds: int
    ) -> JobLease | None:
        with psycopg.connect(self._conninfo) as connection:
            with connection.transaction():
                paused = connection.execute(
                    "SELECT paused FROM pipeline_control WHERE singleton = true"
                ).fetchone()
                if paused is not None and paused[0]:
                    return None
                row = connection.execute(
                    """
                    SELECT state, attempt, max_attempts, next_attempt_at, lease_expires_at
                    FROM ingestion_jobs WHERE id = %s FOR UPDATE
                    """,
                    (job_id,),
                ).fetchone()
                if row is None:
                    return None
                state, attempt, max_attempts, retry_at, lease_expires_at = row
                eligible = state in {"PENDING_OUTBOX", "QUEUED"} or (
                    state == "RETRY_WAIT" and (retry_at is None or retry_at <= _database_now(connection))
                ) or (
                    state == "PROCESSING"
                    and lease_expires_at is not None
                    and lease_expires_at <= _database_now(connection)
                )
                if not eligible:
                    return None
                if attempt >= max_attempts:
                    connection.execute(
                        """
                        UPDATE ingestion_jobs SET state='FAILED', lease_owner=NULL,
                               lease_token=NULL, lease_expires_at=NULL,
                               last_error_code='ATTEMPTS_EXHAUSTED',
                               last_error_message='Maximum processing attempts exhausted',
                               completed_at=now(), updated_at=now()
                        WHERE id=%s
                        """,
                        (job_id,),
                    )
                    connection.execute(
                        """
                        INSERT INTO job_history(job_id,from_state,to_state,reason,attempt,occurred_at)
                        VALUES (%s,%s,'FAILED','maximum processing attempts exhausted',%s,now())
                        """,
                        (job_id, state, attempt),
                    )
                    return None
                token = uuid4()
                claimed = connection.execute(
                    """
                    UPDATE ingestion_jobs
                    SET state='PROCESSING', attempt=attempt+1, lease_owner=%s, lease_token=%s,
                        lease_expires_at=now() + (%s * interval '1 second'),
                        next_attempt_at=NULL, last_error_code=NULL, last_error_message=NULL,
                        updated_at=now()
                    WHERE id=%s
                    RETURNING attempt
                    """,
                    (owner, token, lease_seconds, job_id),
                ).fetchone()
                connection.execute(
                    """
                    INSERT INTO job_history(job_id,from_state,to_state,reason,attempt,occurred_at)
                    VALUES (%s,%s,'PROCESSING','worker lease claimed',%s,now())
                    """,
                    (job_id, state, claimed[0]),
                )
                return JobLease(job_id, int(claimed[0]), token)

    def renew_lease(self, job_id: UUID, token: UUID, lease_seconds: int) -> bool:
        with psycopg.connect(self._conninfo) as connection:
            row = connection.execute(
                """
                UPDATE ingestion_jobs
                SET lease_expires_at=now() + (%s * interval '1 second'), updated_at=now()
                WHERE id=%s AND state='PROCESSING' AND lease_token=%s
                  AND lease_expires_at > now()
                RETURNING id
                """,
                (lease_seconds, job_id, token),
            ).fetchone()
        return row is not None

    def lease_is_current(self, job_id: UUID, token: UUID) -> bool:
        with psycopg.connect(self._conninfo) as connection:
            row = connection.execute(
                """
                SELECT EXISTS (
                    SELECT 1 FROM ingestion_jobs
                    WHERE id=%s AND state='PROCESSING' AND lease_token=%s
                      AND lease_expires_at > now()
                )
                """,
                (job_id, token),
            ).fetchone()
        return bool(row[0])

    def mark_stale(self, job_id: UUID) -> None:
        with psycopg.connect(self._conninfo) as connection:
            with connection.transaction():
                row = connection.execute(
                    "SELECT state, attempt FROM ingestion_jobs WHERE id=%s FOR UPDATE",
                    (job_id,),
                ).fetchone()
                if row is None or row[0] in {"COMPLETED", "FAILED", "CANCELLED"}:
                    return
                connection.execute(
                    """
                    UPDATE ingestion_jobs SET state='CANCELLED', lease_owner=NULL, lease_token=NULL,
                           lease_expires_at=NULL, completed_at=now(), updated_at=now()
                    WHERE id=%s
                    """,
                    (job_id,),
                )
                connection.execute(
                    """
                    INSERT INTO job_history(job_id,from_state,to_state,reason,attempt,occurred_at)
                    VALUES (%s,%s,'CANCELLED','document version was superseded',%s,now())
                    """,
                    (job_id, row[0], row[1]),
                )

    def current_version(self, document_id: UUID) -> int:
        with psycopg.connect(self._conninfo) as connection:
            row = connection.execute(
                "SELECT current_version FROM documents WHERE id = %s",
                (document_id,),
            ).fetchone()
        if row is None:
            raise LookupError("Canonical document does not exist")
        return int(row[0])

    def version_source(
        self, document_id: UUID, document_version: int
    ) -> dict[str, Any] | None:
        with psycopg.connect(self._conninfo) as connection:
            row = connection.execute(
                """
                SELECT v.object_storage_key, v.mime_type, v.language_hint, v.sha256,
                       d.title, d.source, d.source_uri, v.metadata
                FROM document_versions v
                JOIN documents d ON d.id = v.document_id
                WHERE v.document_id = %s AND v.version = %s
                  AND d.current_version = v.version
                """,
                (document_id, document_version),
            ).fetchone()
        if row is None:
            return None
        return {
            "object_storage_key": row[0],
            "mime_type": row[1],
            "language_hint": row[2],
            "content_hash": row[3].strip(),
            "title": row[4],
            "source": row[5],
            "sourceUri": row[6],
            "metadata": row[7],
        }

    def duplicate_matches(
        self, event: IngestionEvent, simhash: int
    ) -> tuple[bool, str | None]:
        bits = simhash_bits(simhash)
        with psycopg.connect(self._conninfo) as connection:
            exact = connection.execute(
                """
                SELECT document_id::text
                FROM document_processing_fingerprints
                WHERE content_hash = %s
                  AND NOT (document_id = %s AND document_version = %s)
                ORDER BY processed_at, document_id
                LIMIT 1
                """,
                (event.content_hash, event.document_id, event.document_version),
            ).fetchone()
            near = connection.execute(
                """
                SELECT document_id::text
                FROM document_processing_fingerprints
                WHERE document_id <> %s
                  AND bit_count(simhash # %s::bit(64)) <= %s
                ORDER BY bit_count(simhash # %s::bit(64)), processed_at, document_id
                LIMIT 1
                """,
                (
                    event.document_id,
                    bits,
                    self._simhash_distance,
                    bits,
                ),
            ).fetchone()
        return exact is not None, None if near is None else str(near[0])

    def record(
        self,
        consumer_group: str,
        event: IngestionEvent,
        status: str,
        simhash: int | None = None,
        job_id: UUID | None = None,
        lease_token: UUID | None = None,
    ) -> None:
        with psycopg.connect(self._conninfo) as connection:
            with connection.transaction():
                if job_id is not None and lease_token is not None:
                    current = connection.execute(
                        """
                        SELECT state, lease_token, lease_expires_at > now()
                        FROM ingestion_jobs WHERE id=%s FOR UPDATE
                        """,
                        (job_id,),
                    ).fetchone()
                    if (current is None or current[0] != "PROCESSING"
                            or current[1] != lease_token or not current[2]):
                        raise LeaseLost()
                connection.execute(
                    """
                    INSERT INTO consumer_receipts
                        (consumer_group, event_id, document_id, document_version, status)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (consumer_group, event_id) DO NOTHING
                    """,
                    (
                        consumer_group,
                        event.event_id,
                        event.document_id,
                        event.document_version,
                        status,
                    ),
                )
                if simhash is not None:
                    connection.execute(
                        """
                        INSERT INTO document_processing_fingerprints
                            (document_id, document_version, content_hash, simhash)
                        VALUES (%s, %s, %s, %s::bit(64))
                        ON CONFLICT (document_id, document_version) DO UPDATE
                        SET content_hash = EXCLUDED.content_hash,
                            simhash = EXCLUDED.simhash,
                            processed_at = now()
                        """,
                        (
                            event.document_id,
                            event.document_version,
                            event.content_hash,
                            simhash_bits(simhash),
                        ),
                    )


class InMemoryStore:
    """Test store implementing the worker receipt and duplicate lookup contract."""

    def __init__(
        self,
        current_versions: dict[str, int] | None = None,
        simhash_distance: int = 5,
    ):
        self.current_versions = current_versions or {}
        self.simhash_distance = simhash_distance
        self.receipts: set[tuple[str, Any]] = set()
        self.fingerprints: list[tuple[str, int, str, int]] = []
        self.version_sources: dict[tuple[str, int], dict[str, Any]] = {}
        self.claims: dict[str, JobLease] = {}
        self.paused = False

    def pipeline_paused(self) -> bool:
        return self.paused

    def job_state(self, job_id: UUID) -> str | None:
        lease = self.claims.get(str(job_id))
        return "PROCESSING" if lease is not None else None

    def claim_job(self, job_id: UUID, owner: str, lease_seconds: int) -> JobLease | None:
        key = str(job_id)
        if self.paused or key in self.claims:
            return None
        lease = JobLease(job_id, 1, uuid4())
        self.claims[key] = lease
        return lease

    def renew_lease(self, job_id: UUID, token: UUID, lease_seconds: int) -> bool:
        lease = self.claims.get(str(job_id))
        return lease is not None and lease.token == token

    def lease_is_current(self, job_id: UUID, token: UUID) -> bool:
        lease = self.claims.get(str(job_id))
        return lease is not None and lease.token == token

    def mark_stale(self, job_id: UUID) -> None:
        self.claims.pop(str(job_id), None)

    def has_receipt(self, consumer_group: str, event_id: UUID) -> bool:
        return (consumer_group, event_id) in self.receipts

    def current_version(self, document_id: UUID) -> int:
        try:
            return self.current_versions[str(document_id)]
        except KeyError as exc:
            raise LookupError("Canonical document does not exist") from exc

    def version_source(
        self, document_id: UUID, document_version: int
    ) -> dict[str, Any] | None:
        return self.version_sources.get((str(document_id), document_version))

    def duplicate_matches(
        self, event: IngestionEvent, simhash: int
    ) -> tuple[bool, str | None]:
        candidates = [
            item
            for item in self.fingerprints
            if (item[0], item[1]) != (str(event.document_id), event.document_version)
        ]
        exact = any(item[2] == event.content_hash for item in candidates)
        near = next(
            (
                item[0]
                for item in candidates
                if item[0] != str(event.document_id)
                and (item[3] ^ simhash).bit_count() <= self.simhash_distance
            ),
            None,
        )
        return exact, near

    def record(
        self,
        consumer_group: str,
        event: IngestionEvent,
        status: str,
        simhash: int | None = None,
        job_id: UUID | None = None,
        lease_token: UUID | None = None,
    ) -> None:
        if job_id is not None and lease_token is not None and not self.lease_is_current(job_id, lease_token):
            raise LeaseLost()
        self.receipts.add((consumer_group, event.event_id))
        if job_id is not None and lease_token is not None:
            self.claims.pop(str(job_id), None)
        if simhash is not None:
            row = (str(event.document_id), event.document_version, event.content_hash, simhash)
            self.fingerprints = [
                item
                for item in self.fingerprints
                if item[:2] != row[:2]
            ]
            self.fingerprints.append(row)


def _database_now(connection: Any) -> Any:
    return connection.execute("SELECT now()").fetchone()[0]
