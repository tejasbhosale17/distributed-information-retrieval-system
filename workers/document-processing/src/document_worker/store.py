from typing import Any
from uuid import UUID

import psycopg

from .events import IngestionEvent
from .processing import simhash_bits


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
    ) -> None:
        with psycopg.connect(self._conninfo) as connection:
            with connection.transaction():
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
    ) -> None:
        self.receipts.add((consumer_group, event.event_id))
        if simhash is not None:
            row = (str(event.document_id), event.document_version, event.content_hash, simhash)
            self.fingerprints = [
                item
                for item in self.fingerprints
                if item[:2] != row[:2]
            ]
            self.fingerprints.append(row)
