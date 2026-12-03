# Copyright 2026 Nikolay Samokhvalov. Apache-2.0 license.
# PgQue includes code derived from PgQ (ISC license,
# Marko Kreen / Skype Technologies OU).

"""PgqueClient -- thin Python wrapper over the pgque SQL API."""

from collections.abc import AsyncIterable, Iterator
from concurrent.futures import Future
import inspect
import json
from typing import Any, Callable, Optional, Union

import psycopg

from .errors import (
    PgqueBatchNotFound,
    PgqueConnectionError,
    PgqueConsumerNotFound,
    PgqueError,
    PgqueQueueNotFound,
    PgqueReceiveOverflowError,
)
from .types import Event, Message, Page, PageResult

_PAGE_SQL = """
select p.status, p.batch_id as page_batch_id, p.page_token::text,
       p.page_number, p.is_last, p.lease_until, p.fence_epoch,
       m.msg_id, m.batch_id, m.type, m.payload, m.retry_count,
       m.created_at, m.extra1, m.extra2, m.extra3, m.extra4, m.ordinality
from {function} as p
left join lateral unnest(p.messages) with ordinality as m on true
order by m.ordinality
"""


def connect(dsn: str, *, autocommit: bool = False) -> "PgqueClient":
    """Open a connection to PostgreSQL and return a ``PgqueClient``.

    The returned client owns the connection and must be closed via
    ``client.close()`` or used as a context manager.

    Args:
        dsn: libpq connection string (``postgresql://...``).
        autocommit: If True, the connection runs in autocommit mode.
            Useful for one-off scripts and consumers that prefer
            implicit transactions per statement.

    Raises:
        PgqueConnectionError: Connection could not be established.
    """
    try:
        conn = psycopg.connect(dsn, autocommit=autocommit)
    except psycopg.OperationalError as e:
        raise PgqueConnectionError(str(e)) from e
    return PgqueClient(conn, _owns_conn=True)


def _wrap_sql_error(
    e: Exception,
    *,
    operation: str | None = None,
    configured_limit: int | None = None,
) -> PgqueError:
    """Map a raw psycopg error to a pgque exception subclass."""
    msg = str(e)
    diag = getattr(e, "diag", None)
    primary = getattr(diag, "message_primary", None) or msg
    sqlstate = getattr(e, "sqlstate", None)
    if (
        sqlstate == "54000"
        and operation in ("receive", "receive_coop")
        and configured_limit is not None
        and primary == f"pgque.{operation}: batch exceeds max_return of {configured_limit}"
    ):
        return PgqueReceiveOverflowError(
            msg,
            sqlstate=sqlstate,
            hint=getattr(diag, "message_hint", None),
            configured_limit=configured_limit,
            operation=operation,
        )
    low = msg.lower()
    if "queue not found" in low:
        return PgqueQueueNotFound(msg)
    if (
        "consumer not registered" in low
        or "consumer not found" in low
        or "not subscriber to queue" in low
    ):
        return PgqueConsumerNotFound(msg)
    if "batch not found" in low or "cannot find data for batch" in low:
        return PgqueBatchNotFound(msg)
    return PgqueError(msg)


class PgqueClient:
    """Thin wrapper around pgque SQL functions.

    By default, methods execute SQL against the wrapped connection
    without managing transactions; the caller decides when to
    ``commit()``/``rollback()``. If the connection is in autocommit
    mode, each statement is its own transaction.

    Use ``pgque.connect(dsn)`` to construct a client that owns its
    connection. Pass an existing ``psycopg.Connection`` to share one
    with application code.
    """

    def __init__(
        self,
        conn: psycopg.Connection,
        *,
        _owns_conn: bool = False,
    ):
        self.conn = conn
        self._owns_conn = _owns_conn

    # --- context manager / lifecycle ------------------------------------

    def __enter__(self) -> "PgqueClient":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def close(self) -> None:
        """Close the underlying connection if owned by this client.

        If the client was constructed with an externally-managed
        connection, ``close()`` is a no-op.
        """
        if self._owns_conn and not self.conn.closed:
            self.conn.close()

    # --- producer -------------------------------------------------------

    def send(
        self,
        queue: str,
        payload: Any = None,
        *,
        type: str = "default",
    ) -> int:
        """Send a single message to a queue.

        Maps to ``pgque.send(queue, payload)`` or
        ``pgque.send(queue, type, payload)``.

        Args:
            queue: Target queue name.
            payload: Message payload. Accepted forms:

                - ``dict`` / ``list`` — JSON-serialised automatically.
                - ``str`` — must be **valid JSON text** (e.g.
                  ``'"hello"'``, ``'{"k": 1}'``, ``'42'``, ``'null'``).
                  The value is cast to ``jsonb`` by PostgreSQL. The
                  Python literal ``"hello"`` has content ``hello``,
                  which is not valid JSON; pass ``'"hello"'`` or
                  ``json.dumps("hello")`` instead.
                - ``None`` — stored as JSON ``null``.
                - :class:`Event` — ``type`` and ``payload`` are unpacked.

            type: Event type (default ``"default"``). Ignored if
                ``payload`` is an ``Event`` (its own ``type`` wins).

        Returns:
            The event ID assigned by pgque.
        """
        if isinstance(payload, Event):
            type = payload.type
            payload = payload.payload

        if isinstance(payload, (dict, list)):
            payload = json.dumps(payload)
        elif payload is None:
            payload = "null"

        try:
            if type and type != "default":
                row = self.conn.execute(
                    "select pgque.send(%s, %s, %s::jsonb)",
                    (queue, type, payload),
                ).fetchone()
            else:
                row = self.conn.execute(
                    "select pgque.send(%s, %s::jsonb)",
                    (queue, payload),
                ).fetchone()
        except psycopg.Error as e:
            raise _wrap_sql_error(e) from e

        return row[0]

    def send_batch(
        self,
        queue: str,
        type: str,
        payloads: list,
    ) -> list[int]:
        """Send multiple messages in one SQL call.

        Maps to ``pgque.send_batch(queue, type, payloads[])`` and returns event
        IDs in input order. The call is atomic inside the current transaction.

        Payload encoding matches ``send``: ``dict``/``list`` values are JSON
        encoded, ``str`` values must already be valid JSON text, and ``None`` is
        stored as JSON ``null`` rather than SQL NULL.
        """
        json_payloads = [
            json.dumps(p) if isinstance(p, (dict, list))
            else ("null" if p is None else p)
            for p in payloads
        ]
        try:
            row = self.conn.execute(
                "select pgque.send_batch(%s, %s, %s::jsonb[])",
                (queue, type, json_payloads),
            ).fetchone()
        except psycopg.Error as e:
            raise _wrap_sql_error(e) from e
        return list(row[0])

    # --- consumer -------------------------------------------------------

    def subscribe(self, queue: str, consumer: str) -> int:
        """Subscribe ``consumer`` to ``queue``.

        Maps to ``pgque.subscribe(queue, consumer)``. Returns ``1`` when a
        subscription row was created and ``0`` when it already existed.
        """
        try:
            row = self.conn.execute(
                "select pgque.subscribe(%s, %s)", (queue, consumer)
            ).fetchone()
        except psycopg.Error as e:
            raise _wrap_sql_error(e) from e
        return row[0]

    def unsubscribe(self, queue: str, consumer: str) -> int:
        """Unsubscribe ``consumer`` from ``queue``.

        Maps to ``pgque.unsubscribe(queue, consumer)``. Returns ``1`` when a
        subscription row was removed and ``0`` when no row existed.
        """
        try:
            row = self.conn.execute(
                "select pgque.unsubscribe(%s, %s)", (queue, consumer)
            ).fetchone()
        except psycopg.Error as e:
            raise _wrap_sql_error(e) from e
        return row[0]

    def receive(
        self,
        queue: str,
        consumer: str,
        max_messages: int = 100,
    ) -> list[Message]:
        """Receive a batch of messages from a queue.

        Maps to ``pgque.receive(queue, consumer, max_messages)``, which
        opens a batch via ``next_batch`` internally. The caller must
        ``ack()`` the batch (with the ``batch_id`` from any returned
        message) to advance the consumer past it. ``max_messages`` is a
        complete-batch safety ceiling. A larger batch returns no partial
        result and raises SQLSTATE 54000. Roll back and retry with a
        resource-safe larger ceiling; never acknowledge the failed receive.
        Ticker thresholds do not cap batch size.

        Args:
            queue: Queue name.
            consumer: Consumer name (must be registered on the queue).
            max_messages: Complete-batch safety ceiling.

        Returns:
            List of ``Message`` objects, possibly empty if no batch is
            currently available (e.g. the ticker has not run since the
            last enqueue).
        """
        try:
            rows = self.conn.execute(
                "select * from pgque.receive(%s, %s, %s)",
                (queue, consumer, max_messages),
            ).fetchall()
        except psycopg.Error as e:
            raise _wrap_sql_error(
                e, operation="receive", configured_limit=max_messages
            ) from e

        return [
            Message(
                msg_id=r[0],
                batch_id=r[1],
                type=r[2],
                payload=r[3],
                retry_count=r[4],
                created_at=r[5],
                extra1=r[6],
                extra2=r[7],
                extra3=r[8],
                extra4=r[9],
            )
            for r in rows
        ]

    def ack(self, batch_id: int) -> int:
        """Acknowledge (finish) a batch. Advances the consumer past it.

        Args:
            batch_id: Batch ID from any ``Message`` in the batch.

        Returns:
            Result returned by ``pgque.ack`` (1 on success).
        """
        try:
            row = self.conn.execute(
                "select pgque.ack(%s)", (batch_id,)
            ).fetchone()
        except psycopg.Error as e:
            raise _wrap_sql_error(e) from e
        return row[0]

    def receive_page(self, queue: str, consumer: str, worker: str,
                     page_size: int = 100, lease: str = "60 seconds") -> Page:
        return self._receive_page("pgque.receive_page(%s, %s, %s, %s, %s::interval)",
                                  (queue, consumer, worker, page_size, lease))

    def receive_page_coop(self, queue: str, consumer: str, subconsumer: str,
                          worker: str, page_size: int = 100,
                          dead_interval: Optional[str] = None,
                          lease: str = "60 seconds") -> Page:
        return self._receive_page(
            "pgque.receive_page_coop(%s, %s, %s, %s, %s, %s::interval, %s::interval)",
            (queue, consumer, subconsumer, worker, page_size, dead_interval, lease))

    def receive_page_partitioned(self, queue: str, consumer: str, slot: int,
                                 n: int, worker: str,
                                 page_size: int = 100) -> Page:
        return self._receive_page(
            "pgque.receive_page_partitioned(%s, %s, %s, %s, %s, %s)",
            (queue, consumer, slot, n, worker, page_size))

    def ack_page(self, page_token: str, worker: str,
                 failures: Optional[list[dict[str, Any]]] = None) -> tuple[str, bool]:
        normalized: list[dict[str, Any]] = []
        for item in (failures or []):
            if isinstance(item, dict) and isinstance(item.get("msg_id"), int) and not isinstance(item.get("msg_id"), bool):
                normalized.append({**item, "msg_id": str(item["msg_id"])})
            else:
                normalized.append(item)
        try:
            row = self.conn.execute(
                "select status, batch_finished from pgque.ack_page(%s::uuid, %s, %s::jsonb)",
                (page_token, worker, json.dumps(normalized)),
            ).fetchone()
        except psycopg.Error as e:
            raise _wrap_sql_error(e) from e
        return row[0], row[1]

    def renew_page(self, page_token: str, worker: str):
        try:
            return self.conn.execute(
                "select pgque.renew_page(%s::uuid, %s)", (page_token, worker)
            ).fetchone()[0]
        except psycopg.Error as e:
            raise _wrap_sql_error(e) from e

    def process_page(self, queue: str, consumer: str, worker: str,
                     handler: Callable[[Message], Any], page_size: int = 100,
                     lease: str = "60 seconds") -> PageResult:
        if not callable(handler):
            raise TypeError("handler must be callable")
        if (inspect.iscoroutinefunction(handler)
                or inspect.isgeneratorfunction(handler)
                or inspect.isasyncgenfunction(handler)):
            raise TypeError("handler must be a synchronous function returning None")
        page = self.receive_page(queue, consumer, worker, page_size, lease)
        if page.status != "page":
            return PageResult(page.status, 0, None)
        for message in page.messages:
            result = handler(message)
            if (inspect.isawaitable(result)
                    or isinstance(result, Future)
                    or isinstance(result, AsyncIterable)
                    or inspect.isgenerator(result)
                    or inspect.isasyncgen(result)
                    or callable(result)
                    or (isinstance(result, Iterator)
                        and not isinstance(result, psycopg.Cursor))):
                if inspect.iscoroutine(result):
                    result.close()
                elif inspect.isgenerator(result):
                    result.close()
                raise TypeError("handler must complete, not return a lazy result")
        _, finished = self.ack_page(page.page_token, worker)
        return PageResult(page.status, len(page.messages), finished)

    def _receive_page(self, function: str, params: tuple) -> Page:
        try:
            rows = self.conn.execute(_PAGE_SQL.format(function=function), params).fetchall()
        except psycopg.Error as e:
            raise _wrap_sql_error(e) from e
        if not rows:
            raise PgqueError("paged receive returned no metadata row")
        first = rows[0]
        if any(r[:7] != first[:7] for r in rows[1:]):
            raise PgqueError("paged receive returned inconsistent metadata rows")
        messages = [Message(r[7], r[8], r[9], r[10], r[11], r[12],
                            r[13], r[14], r[15], r[16])
                    for r in rows if r[7] is not None]
        return Page(first[0], first[1], first[2], first[3], first[4], messages,
                    first[5], first[6])

    def force_next_tick(self, queue: str) -> Optional[int]:
        """Force the next ``pgque.ticker(queue)`` call to insert a tick.

        Maps to ``pgque.force_next_tick(queue)``. The SQL function bumps the
        queue's event sequence so the next ticker pass skips the normal
        ``ticker_max_count`` / ``ticker_max_lag`` thresholds. It does **not**
        insert the tick itself; call ``pgque.ticker`` afterwards (via raw SQL or
        a scheduler).

        Returns:
            The current last tick ID, or ``None`` for a brand-new / skipped
            queue, matching the SQL function.
        """
        try:
            row = self.conn.execute(
                "select pgque.force_next_tick(%s)", (queue,)
            ).fetchone()
        except psycopg.Error as e:
            raise _wrap_sql_error(e) from e
        return row[0]

    def force_tick(self, queue: str) -> Optional[int]:
        """Deprecated compatibility alias for ``force_next_tick``."""
        return self.force_next_tick(queue)

    def ticker(self, queue: str) -> Optional[int]:
        """Run the per-queue ticker for ``queue``.

        Maps to ``pgque.ticker(queue)``. Returns the new tick ID when a tick
        was inserted, or ``None`` when no tick was needed.
        """
        try:
            row = self.conn.execute(
                "select pgque.ticker(%s)", (queue,)
            ).fetchone()
        except psycopg.Error as e:
            raise _wrap_sql_error(e) from e
        return row[0]

    def ticker_all(self) -> int:
        """Run the global ticker across all eligible queues.

        Maps to zero-argument ``pgque.ticker()`` and returns the number of
        queues that received a tick.
        """
        try:
            row = self.conn.execute("select pgque.ticker()").fetchone()
        except psycopg.Error as e:
            raise _wrap_sql_error(e) from e
        return row[0]

    # --- experimental cooperative consumers -----------------------------
    #
    # Function names, edge-case behavior, and signatures for these methods
    # may change before the cooperative API is marked stable. See the
    # client README ("Experimental: cooperative consumers") and
    # ``docs/reference.md`` for context.

    def subscribe_subconsumer(
        self,
        queue: str,
        consumer: str,
        subconsumer: str,
    ) -> int:
        """Register ``subconsumer`` under logical ``consumer`` for ``queue``.

        Maps to ``pgque.subscribe_subconsumer(queue, consumer, subconsumer)``.
        Returns ``1`` for a new registration and ``0`` if the row already
        existed.
        """
        try:
            row = self.conn.execute(
                "select pgque.subscribe_subconsumer(%s, %s, %s)",
                (queue, consumer, subconsumer),
            ).fetchone()
        except psycopg.Error as e:
            raise _wrap_sql_error(e) from e
        return row[0]

    def unsubscribe_subconsumer(
        self,
        queue: str,
        consumer: str,
        subconsumer: str,
        *,
        batch_handling: int = 0,
    ) -> int:
        """Unregister one subconsumer.

        Maps to ``pgque.unsubscribe_subconsumer(queue, consumer,
        subconsumer, batch_handling)``. The default ``batch_handling=0``
        raises if the subconsumer holds an active batch; pass ``1`` to
        route active messages through the same retry/DLQ policy as
        ``nack`` before the row is removed.
        """
        try:
            row = self.conn.execute(
                "select pgque.unsubscribe_subconsumer(%s, %s, %s, %s)",
                (queue, consumer, subconsumer, batch_handling),
            ).fetchone()
        except psycopg.Error as e:
            raise _wrap_sql_error(e) from e
        return row[0]

    def receive_coop(
        self,
        queue: str,
        consumer: str,
        subconsumer: str,
        *,
        max_messages: int = 100,
        dead_interval: Optional[str] = None,
    ) -> list[Message]:
        """Receive a batch of messages for one cooperative subconsumer.

        Maps to ``pgque.receive_coop(queue, consumer, subconsumer,
        max_return, dead_interval)``. The function auto-registers the
        ``coop_main`` and ``coop_member`` rows on first call, so callers
        do not need to ``subscribe_subconsumer`` ahead of time unless
        they want to convert an existing normal consumer.

        Args:
            queue: Queue name.
            consumer: Logical consumer (the ``coop_main`` row).
            subconsumer: Per-worker member name.
            max_messages: Complete-batch safety ceiling. A larger batch
                returns no partial result and raises SQLSTATE 54000. Roll
                back and retry with a resource-safe larger ceiling; never
                acknowledge the failed receive. Ticker thresholds do not
                cap batch size.
            dead_interval: Optional PostgreSQL interval syntax (e.g.
                ``"5 minutes"``). When set, allows takeover of a stale
                sibling's batch under a fresh ``batch_id``; the old
                token is invalidated.

        Returns:
            Possibly-empty list of ``Message`` objects.
        """
        try:
            rows = self.conn.execute(
                "select * from pgque.receive_coop(%s, %s, %s, %s, %s::interval)",
                (queue, consumer, subconsumer, max_messages, dead_interval),
            ).fetchall()
        except psycopg.Error as e:
            raise _wrap_sql_error(
                e, operation="receive_coop", configured_limit=max_messages
            ) from e

        return [
            Message(
                msg_id=r[0],
                batch_id=r[1],
                type=r[2],
                payload=r[3],
                retry_count=r[4],
                created_at=r[5],
                extra1=r[6],
                extra2=r[7],
                extra3=r[8],
                extra4=r[9],
            )
            for r in rows
        ]

    def touch_subconsumer(
        self,
        queue: str,
        consumer: str,
        subconsumer: str,
    ) -> int:
        """Refresh the heartbeat for a registered subconsumer row.

        Maps to ``pgque.touch_subconsumer(queue, consumer, subconsumer)``.
        Does not create a row if one does not already exist; returns the
        number of rows touched (``1`` when the subconsumer is registered,
        ``0`` otherwise).
        """
        try:
            row = self.conn.execute(
                "select pgque.touch_subconsumer(%s, %s, %s)",
                (queue, consumer, subconsumer),
            ).fetchone()
        except psycopg.Error as e:
            raise _wrap_sql_error(e) from e
        return row[0]

    def nack(
        self,
        batch_id: int,
        msg: Message,
        retry_after: Union[int, float] = 60,
        reason: Optional[str] = None,
    ) -> None:
        """Negatively acknowledge a single message.

        Routes the message to the retry queue with a ``retry_after``
        delay. If the message's ``retry_count`` is at or above the
        queue's ``queue_max_retries``, it is moved to the dead-letter
        queue instead.

        After nacking individual messages, the caller should still
        ``ack()`` the batch to finish it.

        Args:
            batch_id: Batch ID.
            msg: The ``Message`` to retry.
            retry_after: Seconds before the message becomes available
                again (default 60).
            reason: Optional reason text (stored on the DLQ row when
                max retries is exceeded).
        """
        try:
            self.conn.execute(
                "select pgque.nack("
                "  %s,"
                "  ROW(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)::pgque.message,"
                "  %s::interval,"
                "  %s"
                ")",
                (
                    batch_id,
                    msg.msg_id,
                    msg.batch_id,
                    msg.type,
                    json.dumps(msg.payload)
                    if isinstance(msg.payload, (dict, list))
                    else msg.payload,
                    msg.retry_count,
                    msg.created_at,
                    msg.extra1,
                    msg.extra2,
                    msg.extra3,
                    msg.extra4,
                    f"{retry_after} seconds",
                    reason,
                ),
            )
        except psycopg.Error as e:
            raise _wrap_sql_error(e) from e
