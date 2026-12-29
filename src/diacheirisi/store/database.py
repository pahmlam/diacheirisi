"""Async SQLite WAL database interface with dedicated writer thread and reader pool."""

import asyncio
import queue
import sqlite3
import threading
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from typing import TypeVar

from diacheirisi.schemas.errors import DiacheirisiError, StorageError

T = TypeVar("T")

type SqlParam = str | int | float | bytes | None
type SqlParams = Sequence[SqlParam] | dict[str, SqlParam]


def _configure_connection(conn: sqlite3.Connection, *, read_only: bool) -> None:
    """Apply required WAL, foreign-key, busy-timeout, and synchronous pragmas."""
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 5000")
    if read_only:
        conn.execute("PRAGMA query_only = ON")
    else:
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA synchronous = NORMAL")


class _WriterStopSignal:
    """Sentinel placed in the writer queue to terminate the writer thread."""


_STOP_SIGNAL = _WriterStopSignal()


class _WriterWorkItem:
    """Single unit of work submitted to the dedicated SQLite writer thread."""

    def __init__(
        self,
        fn: Callable[[sqlite3.Connection], object],
        future: asyncio.Future[object],
        loop: asyncio.AbstractEventLoop,
    ) -> None:
        """Bind callback, target future, and caller event loop."""
        self.fn = fn
        self.future = future
        self.loop = loop


class WriteTransaction:
    """Async handle executing SQL statements sequentially on the open writer transaction."""

    def __init__(
        self,
        dispatch: Callable[[Callable[[sqlite3.Connection], object]], Awaitable[object]],
    ) -> None:
        """Bind transaction handle to its writer-thread dispatcher."""
        self._dispatch = dispatch

    async def execute(self, sql: str, params: SqlParams = ()) -> sqlite3.Cursor:
        """Execute a parameterized write statement inside the active transaction."""
        res = await self._dispatch(lambda conn: conn.execute(sql, params))
        assert isinstance(res, sqlite3.Cursor)
        return res

    async def executemany(self, sql: str, seq_of_params: Sequence[SqlParams]) -> sqlite3.Cursor:
        """Execute a parameterized statement across multiple parameter sets."""
        res = await self._dispatch(lambda conn: conn.executemany(sql, seq_of_params))
        assert isinstance(res, sqlite3.Cursor)
        return res

    async def fetch_one(self, sql: str, params: SqlParams = ()) -> sqlite3.Row | None:
        """Fetch a single row inside the active write transaction."""
        res = await self._dispatch(lambda conn: conn.execute(sql, params).fetchone())
        return res if isinstance(res, sqlite3.Row) else None

    async def fetch_all(self, sql: str, params: SqlParams = ()) -> list[sqlite3.Row]:
        """Fetch all matching rows inside the active write transaction."""
        res = await self._dispatch(lambda conn: conn.execute(sql, params).fetchall())
        assert isinstance(res, list)
        return res  # type: ignore[return-value]

    async def run(self, fn: Callable[[sqlite3.Connection], T]) -> T:
        """Run a synchronous multi-statement callback on the writer thread inside this tx."""
        res = await self._dispatch(fn)
        return res  # type: ignore[return-value]


class Database:
    """SQLite database coordinator enforcing single-writer serialization and pooled reads."""

    def __init__(self, db_path: Path, *, max_read_workers: int = 4) -> None:
        """Initialize database paths and thread coordination primitives."""
        self._db_path = db_path
        self._max_read_workers = max(1, max_read_workers)
        self._writer_queue: queue.Queue[_WriterWorkItem | _WriterStopSignal] = queue.Queue()
        self._writer_thread: threading.Thread | None = None
        self._writer_conn: sqlite3.Connection | None = None
        self._write_lock = asyncio.Lock()
        self._read_pool: ThreadPoolExecutor | None = None
        self._read_local = threading.local()
        self._reader_conns: list[sqlite3.Connection] = []
        self._reader_conns_lock = threading.Lock()
        self._is_open = False

    @property
    def db_path(self) -> Path:
        """Return the configured SQLite file path."""
        return self._db_path

    async def __aenter__(self) -> Database:
        """Open the database when entering an async context manager."""
        await self.open()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: object,
    ) -> None:
        """Close the database cleanly when leaving an async context manager."""
        await self.close()

    async def open(self) -> None:
        """Open the SQLite WAL writer thread and bounded reader thread pool."""
        if self._is_open:
            return
        try:
            self._db_path.parent.mkdir(parents=True, exist_ok=True)
            ready_event = threading.Event()
            startup_error: list[BaseException] = []
            self._writer_thread = threading.Thread(
                target=self._writer_loop,
                args=(ready_event, startup_error),
                name="diacheirisi-sqlite-writer",
                daemon=True,
            )
            self._writer_thread.start()
            await asyncio.to_thread(ready_event.wait)
            if startup_error:
                raise startup_error[0]
            self._read_pool = ThreadPoolExecutor(
                max_workers=self._max_read_workers,
                thread_name_prefix="diacheirisi-sqlite-reader",
            )
            self._is_open = True
        except DiacheirisiError:
            raise
        except (sqlite3.Error, OSError) as exc:
            raise StorageError(
                f"Failed to open SQLite database at '{self._db_path}': {exc}",
                details={"cause": type(exc).__name__},
            ) from exc

    async def close(self) -> None:
        """Drain pending operations and close writer and reader SQLite connections."""
        if not self._is_open:
            return
        self._is_open = False
        if self._read_pool is not None:
            pool = self._read_pool
            self._read_pool = None
            await asyncio.to_thread(pool.shutdown, True)
        with self._reader_conns_lock:
            for conn in self._reader_conns:
                with suppress(sqlite3.Error):
                    conn.close()
            self._reader_conns.clear()
        if self._writer_thread is not None:
            self._writer_queue.put(_STOP_SIGNAL)
            await asyncio.to_thread(self._writer_thread.join, 5.0)
            self._writer_thread = None

    def _writer_loop(
        self,
        ready_event: threading.Event,
        startup_error: list[BaseException],
    ) -> None:
        """Run the dedicated writer thread loop owning the single writable connection."""
        conn: sqlite3.Connection | None = None
        try:
            # isolation_level=None lets write_tx manage BEGIN IMMEDIATE / COMMIT / ROLLBACK.
            conn = sqlite3.connect(
                str(self._db_path),
                timeout=5.0,
                isolation_level=None,
                check_same_thread=False,
            )
            _configure_connection(conn, read_only=False)
            self._writer_conn = conn
        except BaseException as exc:
            startup_error.append(exc)
            ready_event.set()
            return

        ready_event.set()
        try:
            while True:
                item = self._writer_queue.get()
                if isinstance(item, _WriterStopSignal):
                    break
                try:
                    result = item.fn(conn)
                except BaseException as exc:
                    item.loop.call_soon_threadsafe(self._resolve_future_err, item.future, exc)
                else:
                    item.loop.call_soon_threadsafe(self._resolve_future_ok, item.future, result)
        finally:
            self._writer_conn = None
            with suppress(sqlite3.Error):
                conn.close()

    @staticmethod
    def _resolve_future_ok(future: asyncio.Future[object], result: object) -> None:
        """Complete an awaiting future with a result if not already cancelled."""
        if not future.done():
            future.set_result(result)

    @staticmethod
    def _resolve_future_err(future: asyncio.Future[object], exc: BaseException) -> None:
        """Complete an awaiting future with an exception if not already cancelled."""
        if not future.done():
            future.set_exception(exc)

    async def _run_on_writer(self, fn: Callable[[sqlite3.Connection], T]) -> T:
        """Dispatch a synchronous callable onto the writer thread and wrap DB/OS errors."""
        if not self._is_open:
            raise StorageError("Database is not open")
        loop = asyncio.get_running_loop()
        future: asyncio.Future[object] = loop.create_future()

        def _wrapped(conn: sqlite3.Connection) -> object:
            """Execute the synchronous writer callback on the writer thread."""
            return fn(conn)

        self._writer_queue.put(_WriterWorkItem(_wrapped, future, loop))
        try:
            result = await future
        except DiacheirisiError:
            raise
        except (sqlite3.Error, OSError) as exc:
            raise StorageError(
                f"SQLite write failure: {exc}",
                details={"cause": type(exc).__name__},
            ) from exc
        return result  # type: ignore[return-value]

    def _get_reader_conn(self) -> sqlite3.Connection:
        """Return or create the thread-local read-only SQLite connection for a pool worker."""
        existing = getattr(self._read_local, "conn", None)
        if isinstance(existing, sqlite3.Connection):
            return existing
        conn = sqlite3.connect(
            str(self._db_path),
            timeout=5.0,
            isolation_level=None,
            check_same_thread=False,
        )
        _configure_connection(conn, read_only=True)
        self._read_local.conn = conn
        with self._reader_conns_lock:
            self._reader_conns.append(conn)
        return conn

    async def read(self, fn: Callable[[sqlite3.Connection], T]) -> T:
        """Execute a read-only query callback on the bounded reader thread pool."""
        if not self._is_open or self._read_pool is None:
            raise StorageError("Database is not open")
        loop = asyncio.get_running_loop()

        def _task() -> T:
            """Borrow thread-local read connection and execute query callback."""
            conn = self._get_reader_conn()
            return fn(conn)

        try:
            return await loop.run_in_executor(self._read_pool, _task)
        except DiacheirisiError:
            raise
        except (sqlite3.Error, OSError) as exc:
            raise StorageError(
                f"SQLite read failure: {exc}",
                details={"cause": type(exc).__name__},
            ) from exc

    async def fetch_one(self, sql: str, params: SqlParams = ()) -> sqlite3.Row | None:
        """Execute a parameterized SELECT and return at most one row."""
        return await self.read(lambda conn: conn.execute(sql, params).fetchone())

    async def fetch_all(self, sql: str, params: SqlParams = ()) -> list[sqlite3.Row]:
        """Execute a parameterized SELECT and return all matching rows."""
        return await self.read(lambda conn: conn.execute(sql, params).fetchall())

    @asynccontextmanager
    async def write_tx(self) -> AsyncGenerator[WriteTransaction]:
        """Open an atomic write transaction serialized on the dedicated writer thread."""
        if not self._is_open:
            raise StorageError("Database is not open")
        async with self._write_lock:
            await self._run_on_writer(lambda conn: conn.execute("BEGIN IMMEDIATE"))
            tx = WriteTransaction(self._run_on_writer)
            try:
                yield tx
            except BaseException as exc:
                with suppress(StorageError):
                    await self._run_on_writer(lambda conn: conn.execute("ROLLBACK"))
                if isinstance(exc, (sqlite3.Error, OSError)) and not isinstance(
                    exc, DiacheirisiError
                ):
                    raise StorageError(
                        f"SQLite write transaction rolled back: {exc}",
                        details={"cause": type(exc).__name__},
                    ) from exc
                raise
            else:
                try:
                    await self._run_on_writer(lambda conn: conn.execute("COMMIT"))
                except BaseException:
                    with suppress(StorageError):
                        await self._run_on_writer(lambda conn: conn.execute("ROLLBACK"))
                    raise

    async def backup_to(self, destination: Path) -> None:
        """Create a consistent SQLite backup snapshot at destination using the backup API."""
        if not self._is_open:
            raise StorageError("Database is not open")

        def _do_backup(src_conn: sqlite3.Connection) -> None:
            """Run SQLite online backup API from the live writer connection to destination."""
            destination.parent.mkdir(parents=True, exist_ok=True)
            dst_conn = sqlite3.connect(str(destination))
            try:
                src_conn.backup(dst_conn)
            finally:
                dst_conn.close()

        async with self._write_lock:
            await self._run_on_writer(_do_backup)
