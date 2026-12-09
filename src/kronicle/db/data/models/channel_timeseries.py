# kronicle/db/data/models/channel_timeseries.py

from __future__ import annotations

from typing import Any
from uuid import UUID

from asyncpg.pool import PoolConnectionProxy

from kronicle.db.data.models.channel_metadata import ChannelMetadata
from kronicle.db.data.models.channel_schema import ChannelSchema
from kronicle.db.data.query.row_fetch_context import RowFetchContext
from kronicle.errors.error_types import BadRequestError, NotFoundError
from kronicle.schemas.payload.op_feedback import OpFeedback
from kronicle.utils.asyncpg_utils import table_exists
from kronicle.utils.dev_logs import log_i, log_w
from kronicle.utils.str_utils import ensure_uuid4, uuid_to_str

mod = "chan_ts"


class ChannelTimeseries:
    """
    ChannelTimeseries represents the runtime, database-bound instance
    of a channel's timeseries.

    Responsibilities:
    - Bind a ChannelSchema to a specific channel_id.
    - Define table naming.
    - Generate CREATE TABLE SQL.
    - Define INSERT column order.
    - Convert validated rows to DB tuples.
    - Verify DB structure compatibility at startup.
    - Maintain an in-memory buffer of validated rows.

    It is:
    - Storage-aware.
    - Responsible for DB materialization.
    - The guardian of schema ↔ table consistency.

    It does NOT:
    - Mutate the ChannelSchema.
    - Redefine structural validation rules.

    Immutable fields:
    - channel_id
    - channel_schema

    Mutable operations:
    - add_rows, set_rows
    - fetch, insert, delete
    """

    _NAMESPACE: str = ChannelMetadata.namespace()

    def __init__(
        self,
        channel_id: UUID,
        channel_schema: ChannelSchema,
        op_feedback: OpFeedback | None = None,
    ):
        self.channel_id = ensure_uuid4(channel_id)
        self.channel_schema = channel_schema
        self._rows: list[dict[str, Any]] = []
        self.op_feedback: OpFeedback = op_feedback or OpFeedback()
        self._inserted_row_ids: list[int] = []

    # ----------------------------------------------------------------------------------------------
    # Serialization
    # ----------------------------------------------------------------------------------------------
    def to_json(self) -> dict:
        return {"row_nb": len(self._rows)}

    # ----------------------------------------------------------------------------------------------
    # Table Identity
    # ----------------------------------------------------------------------------------------------
    @property
    def table_name(self) -> str:
        return f"channel_{self.channel_id.hex}"

    @property
    def namespace(self) -> str:
        return self._NAMESPACE

    @property
    def table(self) -> str:
        return f"{self.namespace}.{self.table_name}"

    # ----------------------------------------------------------------------------------------------
    # DB Column Layout
    # ----------------------------------------------------------------------------------------------
    @property
    def _sql_insert_columns(self) -> list[str]:
        """
        Columns used for INSERT statements (row_id excluded).
        """
        return ["time"] + list(self.channel_schema.user_columns.keys()) + ["received_at"]

    # ----------------------------------------------------------------------------------------------
    # DB tuple Conversion
    # ----------------------------------------------------------------------------------------------
    def get_db_tuples(self) -> list[tuple]:
        """
        Convert stored rows into DB-ready tuples.
        All columns (required and optional) are guaranteed to exist in each row.
        """
        cols = self._sql_insert_columns
        return [tuple(row[col] for col in cols) for row in self._rows]

    # ----------------------------------------------------------------------------------------------
    # Row Handling
    # ----------------------------------------------------------------------------------------------
    @property
    def rows(self):
        return self._rows

    @property
    def inserted_row_ids(self) -> list[int]:
        """BIGSERIAL row_id values returned after the last insert."""
        return list(self._inserted_row_ids)

    def add_rows(
        self, rows: list[dict[str, Any]], *, strict: bool = False, from_user: bool = True
    ) -> ChannelTimeseries:
        """
        Validate and store multiple rows in the channel timeseries.

        Responsibilities:
        - Validates each row against the associated ChannelSchema.
        - Stores all successfully validated rows in-memory.
        - Collects per-row validation errors in op_feedback field.

        Parameters:
        -----------
        rows : list[dict[str, Any]]
            List of input rows to validate and store.
        strict : bool, default=False
            If True, raises BadRequestError after validating all rows
            if any row failed validation.
            If False, stores valid rows and adds a warnings in op_feedback field.

        Returns:
        --------
        self : ChannelTimeseries
            self with updated op_feedback field

        Raises:
        -------
        BadRequestError
            - If `rows` is empty.
            - If `strict=True` and any row fails validation.
            - If no rows are valid (even if `strict=False`).

        Notes:
        ------
        - Row indices in warnings are 1-based and zero-padded for readability.
        - Validated rows are appended to `self._rows`.
        - This method replaces the previous ProcessedPayload._validate_rows functionality.
        """
        if not rows:
            raise BadRequestError("No rows to validate", details={"channel_id": uuid_to_str(self.channel_id)})

        validated_rows = []

        pad_width = len(str(len(rows)))
        for idx, row in enumerate(rows, start=1):
            try:
                validated_rows.append(self.channel_schema.validate_row(row, from_user=from_user))
            except ValueError as e:
                row_label = f"row_{str(idx).zfill(pad_width)}"
                self.op_feedback.add_detail(message=str(e), field="rows", subfield=row_label)

        if strict and self.op_feedback.has_details:
            raise BadRequestError(
                "Validation failed for some rows",
                details=self.op_feedback.json(),
            )

        if self.rows and not validated_rows:
            # No valid rows survived
            self.op_feedback.add_detail("No valid rows to insert", field="rows")
            raise BadRequestError(
                "No valid rows to insert",
                details=self.op_feedback.json(),
            )

        self._rows.extend(validated_rows)
        return self

    def clear_rows(self) -> None:
        self._rows.clear()

    def set_rows(self, rows: list[dict[str, Any]], *, from_user: bool = False) -> None:
        self.clear_rows()
        self.add_rows(rows, from_user=from_user)

    def __len__(self) -> int:
        return len(self._rows)

    # ----------------------------------------------------------------------------------------------
    # DB Schema Verification
    # ----------------------------------------------------------------------------------------------
    def verify_db_schema(self, db_columns: dict[str, str]) -> None:
        """
        Verify live DB columns match this schema strictly.
        Raises ValueError if mismatch is detected.
        """
        expected_types = {col: col_type.db_type for col, col_type in self.channel_schema.user_columns.items()}

        for col, expected in expected_types.items():
            actual = db_columns.get(col)
            if actual is None:
                raise ValueError(f"Missing column '{col}' in DB table {self.table}")
            if actual.upper() != expected.upper():
                raise ValueError(f"Column '{col}' type mismatch (expected {expected}, found {actual})")

        system_cols = {"time", "received_at", "row_id"}
        extra_cols = set(db_columns) - set(expected_types) - system_cols
        if extra_cols:
            raise ValueError(f"Unexpected columns in DB table {self.table}: {extra_cols}")

    # ----------------------------------------------------------------------------------------------
    # User-facing rows
    # ----------------------------------------------------------------------------------------------
    def to_user_rows(self, *, skip_received: bool = True) -> list[dict[str, Any]]:
        """
        Convert internal DB rows into user-facing rows.

        Responsibilities:
        - Renames columns according to the original user-provided names.
        - Optionally skips system/internal fields like 'received_at'.
        - Returns a list of dicts ready to be serialized to the user.

        Parameters
        ----------
        skip_received : bool, default=True
            If True, remove the 'received_at' field from each row.

        Returns
        -------
        list[dict[str, Any]]
            List of rows with user column names.
        """
        user_rows = []

        for row in self._rows:
            user_row = {}
            for db_col, val in row.items():
                if skip_received and db_col == "received_at":
                    continue
                # Get user column name from schema, fallback to db_col
                user_col = self.channel_schema.get_usr_col_name(db_col)
                user_row[user_col] = val
            user_rows.append(user_row)

        return user_rows

    # ----------------------------------------------------------------------------------------------
    # SQL Table Definition
    # ----------------------------------------------------------------------------------------------
    def create_table_sql(self) -> str:
        """
        Generate CREATE TABLE SQL based on the schema.

        TimescaleDB requires the partitioning column to be part of the primary
        key, so the PK is the composite ``(time, row_id)`` with ``time`` leading.
        """
        user_columns_sql = []
        for col, col_type in self.channel_schema.user_columns.items():
            user_columns_sql.append(f"{col} {col_type.db_type}{'' if col_type.optional else ' NOT NULL'}")

        return f"""
        CREATE TABLE IF NOT EXISTS {self.table} (
            row_id BIGSERIAL,
            time TIMESTAMPTZ NOT NULL,
            {", ".join(user_columns_sql)},
            received_at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (time, row_id)
        );
        """.strip()

    # ----------------------------------------------------------------------------------------------
    # DB operations
    # ----------------------------------------------------------------------------------------------
    async def table_exists(self, db: PoolConnectionProxy) -> bool:
        """Return True if the ChannelMetadata table exists."""
        return await table_exists(db, namespace=self.namespace, table_name=self.table_name)

    async def ensure_table(self, db: PoolConnectionProxy):
        """Ensure the table exists in the database and is a TimescaleDB hypertable."""
        if await self.table_exists(db):
            return
        await db.execute(self.create_table_sql())
        await self._convert_to_hypertable(db)

    async def _is_hypertable(self, db: PoolConnectionProxy) -> bool:
        """Check if the table is already a TimescaleDB hypertable."""
        result = await db.fetchval(
            "SELECT 1 FROM timescaledb_information.hypertables "
            "WHERE hypertable_schema = $1 AND hypertable_name = $2",
            self.namespace,
            self.table_name,
        )
        return result is not None

    async def _convert_to_hypertable(self, db: PoolConnectionProxy):
        """Convert the table to a TimescaleDB hypertable if not already one (for later use)."""
        if await self._is_hypertable(db):
            return
        # ``self.table`` is ``<constant namespace>.channel_<UUID hex>``: no user input reaches it.
        await db.execute(
            f"SELECT * FROM create_hypertable('{self.table}', 'time', "  # ``self.table`` is constant # nosec B608
            f"if_not_exists => TRUE, "
            f"create_default_indexes => TRUE"
            f")"
        )

    async def count_rows(self, db: PoolConnectionProxy) -> int:
        """
        Return the total number of rows in the channel's timeseries table.
        """
        if not await self.table_exists(db):
            return 0
        query = f"SELECT COUNT(*) FROM {self.table}"  # nosec B608
        result = await db.fetchval(query)
        return result or 0

    async def fetch(self, db: PoolConnectionProxy, *, context: RowFetchContext) -> ChannelTimeseries:
        """
        Fetch rows from the timeseries table for this channel.

        Parameters
        ----------
        db : asyncpg.Connection
            Connection to the database
        filter : RequestFilter | None
            Optional filter with from_date, to_date, limit, offset, skip_received

        Returns
        -------
        self : ChannelTimeseries
            Instance with rows populated from DB
        """
        here = "fetch_rows"

        if not await self.table_exists(db):
            log_w(here, f"Table '{self.table}' not found, returning empty list")
            self.clear_rows()
            return self

        sql_fragment, params = context.to_sql()
        # ``sql_fragment`` is parameterized ($N) with whitelisted columns; ``self.table`` is from a UUID.
        sql_req = f"SELECT * FROM {self.table} {sql_fragment}"  # nosec B608
        rows = await db.fetch(sql_req, *params)
        self.set_rows([dict(r) for r in rows])
        return self

    async def fetch_by_row_id(self, db: PoolConnectionProxy, *, row_id: int) -> ChannelTimeseries:
        """Fetch a single row by its row_id."""
        if not await self.table_exists(db):
            self.clear_rows()
            return self

        sql_req = f"SELECT * FROM {self.table} WHERE row_id = $1"  # nosec B608
        rows = await db.fetch(sql_req, row_id)
        self.set_rows([dict(r) for r in rows])
        return self

    async def insert(self, db: PoolConnectionProxy, *, strict: bool = False) -> ChannelTimeseries:
        """
        Append all rows currently held in the ChannelTimeseries into the DB.
        Doesn't update existing rows.

        Parameters
        ----------
        db : asyncpg.Connection
        strict : bool
            If True, aborts insertion if any row fails validation

        Returns
        -------
        self : ChannelTimeseries
            Instance with successfully inserted rows and updated op_feedback field with potential warnings
        """
        here = "insert"

        if not self._rows:
            return self

        pad_width = len(str(len(self.rows)))

        tuples = self.get_db_tuples()
        cols = self._sql_insert_columns
        placeholders = [f"${i + 1}" for i in range(len(cols))]

        # ``self.table`` is from a UUID; ``cols`` are ``[a-z0-9_]`` identifiers validated by
        # ChannelSchema (``normalize_pg_identifier``); values are bound placeholders ($N).
        sql = (
            f"INSERT INTO {self.table} ({', '.join(cols)}) "  # nosec B608
            f"VALUES ({', '.join(placeholders)}) "
            "RETURNING row_id"
        )

        await self.ensure_table(db)

        self._inserted_row_ids.clear()
        for idx, row_tuple in enumerate(tuples):
            try:
                result = await db.fetchrow(sql, *row_tuple)
                self._inserted_row_ids.append(result["row_id"])
            except Exception as e:
                row_label = f"row_{str(idx).zfill(pad_width)}"
                self.op_feedback.add_detail(message=str(e), field="rows", subfield=row_label)

        if strict and self.op_feedback.has_details:
            log_w(here, "Failed to insert some rows", self.op_feedback.json())
            raise BadRequestError(
                "Failed to insert some rows",
                details=self.op_feedback.json(),
            )

        return self

    async def delete(self, db: PoolConnectionProxy, *, context: RowFetchContext) -> ChannelTimeseries:
        """
        Delete rows in the timeseries table based on filter.

        Parameters
        ----------
        db : asyncpg.Connection
        context : RowFetchContext

        Returns
        -------
        self : ChannelTimeseries
            Instance containing the rows that were deleted
        """
        here = "delete"

        if not await self.table_exists(db):
            log_w(here, f"Table '{self.table}' not found, cannot delete")
            raise NotFoundError(f"No timeseries stored for channel '{self.channel_id}'")

        sql_fragment, params = context.to_sql(include_sort=False, include_pagination=False)

        # ``sql_fragment`` is parameterized ($N) with whitelisted columns; ``self.table`` is from a UUID.
        sql_req = f"DELETE FROM {self.table} {sql_fragment} RETURNING *"  # nosec B608
        rows = await db.fetch(sql_req, *params)
        self.set_rows([dict(r) for r in rows])
        return self

    async def drop(self, db: PoolConnectionProxy) -> ChannelTimeseries | None:
        """
        Drop the entire timeseries table for this channel.

        Warning:
            This permanently deletes all rows and the table itself.
        """
        here = "drop"
        if not await self.table_exists(db):
            log_w(here, f"Table '{self.table}' not found, nothing to drop")
            return
        sql_fetch = f"SELECT * FROM {self.table}"  # nosec B608
        rows = await db.fetch(sql_fetch)
        rows_data = [dict(r) for r in rows]

        sql_drop = f"DROP TABLE {self.table}"
        await db.execute(sql_drop)
        log_i(here, f"Table '{self.table}' dropped, {len(rows_data)} rows were removed")
        self.clear_rows()
        if rows_data:
            self.add_rows(rows_data)
        return self
