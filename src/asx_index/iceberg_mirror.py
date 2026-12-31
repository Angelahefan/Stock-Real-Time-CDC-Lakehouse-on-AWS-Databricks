"""PyIceberg adapter for the Gold daily mirror table.

Works against any PyIceberg catalog: AWS Glue in production
(``type=glue``), a local SQL/SQLite catalog in the sandbox. The table
is partitioned by trading_date (identity); publishing overwrites only
the window partitions, so reruns are idempotent and older history is
untouched.
"""

from __future__ import annotations

from datetime import date
from typing import Any

from asx_index.iceberg_publish import (
    MIRROR_NAMESPACE,
    MIRROR_TABLE,
    GoldDailyRow,
    PublishWindow,
    row_from_mapping,
)


def _iceberg_schema():
    from pyiceberg.schema import Schema
    from pyiceberg.types import (
        BooleanType,
        DateType,
        DoubleType,
        IntegerType,
        LongType,
        NestedField,
        StringType,
    )

    return Schema(
        NestedField(1, "symbol", StringType(), required=True),
        NestedField(2, "trading_date", DateType(), required=True),
        NestedField(3, "open", DoubleType(), required=True),
        NestedField(4, "high", DoubleType(), required=True),
        NestedField(5, "low", DoubleType(), required=True),
        NestedField(6, "close", DoubleType(), required=True),
        NestedField(7, "volume", LongType(), required=False),
        NestedField(8, "volume_data_complete", BooleanType(), required=True),
        NestedField(9, "bar_count", IntegerType(), required=True),
    )


def _partition_spec():
    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.transforms import IdentityTransform

    return PartitionSpec(
        PartitionField(
            source_id=2,
            field_id=1000,
            transform=IdentityTransform(),
            name="trading_date",
        )
    )


def _arrow_table(rows: list[GoldDailyRow]):
    import pyarrow as pa

    # Nullable flags must match the Iceberg schema's required fields,
    # or PyIceberg rejects the write as a schema mismatch.
    schema = pa.schema(
        [
            pa.field("symbol", pa.string(), nullable=False),
            pa.field("trading_date", pa.date32(), nullable=False),
            pa.field("open", pa.float64(), nullable=False),
            pa.field("high", pa.float64(), nullable=False),
            pa.field("low", pa.float64(), nullable=False),
            pa.field("close", pa.float64(), nullable=False),
            pa.field("volume", pa.int64(), nullable=True),
            pa.field("volume_data_complete", pa.bool_(), nullable=False),
            pa.field("bar_count", pa.int32(), nullable=False),
        ]
    )
    return pa.Table.from_pylist(
        [
            {
                "symbol": r.symbol,
                "trading_date": r.trading_date,
                "open": r.open,
                "high": r.high,
                "low": r.low,
                "close": r.close,
                "volume": r.volume,
                "volume_data_complete": r.volume_data_complete,
                "bar_count": r.bar_count,
            }
            for r in rows
        ],
        schema=schema,
    )


class PyIcebergMirror:
    """IcebergMirror port backed by a PyIceberg catalog."""

    def __init__(
        self,
        catalog: Any,
        *,
        namespace: str = MIRROR_NAMESPACE,
        table: str = MIRROR_TABLE,
        location: str | None = None,
    ) -> None:
        self._catalog = catalog
        self._namespace = namespace
        self._table_name = table
        self._location = location

    @property
    def identifier(self) -> tuple[str, str]:
        return (self._namespace, self._table_name)

    def _ensure_table(self):
        from pyiceberg.exceptions import (
            NamespaceAlreadyExistsError,
            NoSuchTableError,
        )

        try:
            return self._catalog.load_table(self.identifier)
        except NoSuchTableError:
            # Only create the namespace on first publish. Calling
            # create_namespace unconditionally makes Glue attempt
            # CreateDatabase on every run, which a least-privilege
            # publisher role (no glue:CreateDatabase) is denied --
            # AccessDeniedException, not NamespaceAlreadyExistsError.
            try:
                self._catalog.create_namespace(self._namespace)
            except NamespaceAlreadyExistsError:
                pass
            kwargs: dict[str, Any] = {
                "schema": _iceberg_schema(),
                "partition_spec": _partition_spec(),
                "properties": {"write.format.default": "parquet"},
            }
            if self._location:
                kwargs["location"] = self._location
            return self._catalog.create_table(self.identifier, **kwargs)

    def overwrite_window(
        self, window: PublishWindow, rows: list[GoldDailyRow]
    ) -> int | None:
        from pyiceberg.expressions import And, GreaterThanOrEqual, LessThanOrEqual

        table = self._ensure_table()
        overwrite_filter = And(
            GreaterThanOrEqual("trading_date", window.start.isoformat()),
            LessThanOrEqual("trading_date", window.end.isoformat()),
        )
        table.overwrite(_arrow_table(rows), overwrite_filter=overwrite_filter)
        snapshot = table.current_snapshot()
        return snapshot.snapshot_id if snapshot is not None else None

    def read_window(self, window: PublishWindow) -> list[GoldDailyRow]:
        from pyiceberg.exceptions import NoSuchTableError
        from pyiceberg.expressions import And, GreaterThanOrEqual, LessThanOrEqual

        try:
            table = self._catalog.load_table(self.identifier)
        except NoSuchTableError:
            return []
        row_filter = And(
            GreaterThanOrEqual("trading_date", window.start.isoformat()),
            LessThanOrEqual("trading_date", window.end.isoformat()),
        )
        records = table.scan(row_filter=row_filter).to_arrow().to_pylist()
        rows = [row_from_mapping(r) for r in records]
        # Partition pruning is an optimization, not the contract:
        # enforce the window again on the read side.
        return sorted(
            (r for r in rows if r.trading_date in window.dates),
            key=lambda r: (r.trading_date, r.symbol),
        )

    def read_all_dates(self) -> list[date]:
        from pyiceberg.exceptions import NoSuchTableError

        try:
            table = self._catalog.load_table(self.identifier)
        except NoSuchTableError:
            return []
        records = table.scan(selected_fields=("trading_date",)).to_arrow()
        return sorted(set(records.column("trading_date").to_pylist()))
