"""Unit tests for the Iceberg Gold mirror publisher.

Pure-logic tests run anywhere; the PyIceberg round-trip tests need
pyiceberg+pyarrow (requirements-iceberg.txt) and skip without them.
"""

from datetime import date, timedelta

import pytest

from asx_index.iceberg_publish import (
    GoldDailyRow,
    PublishBlocked,
    PublishReconcileError,
    PublishWindow,
    check_recon_gate,
    publish,
    reconcile,
    row_from_mapping,
    select_window,
)

D0 = date(2026, 12, 21)


def make_row(day: date, close: float = 8800.0) -> GoldDailyRow:
    return GoldDailyRow(
        symbol="^AXJO",
        trading_date=day,
        open=close - 10,
        high=close + 20,
        low=close - 30,
        close=close,
        volume=123456,
        volume_data_complete=True,
        bar_count=72,
    )


def make_rows(days: int = 7) -> list[GoldDailyRow]:
    return [make_row(D0 + timedelta(days=i), 8800.0 + i) for i in range(days)]


class FakeSource:
    def __init__(self, rows, statuses=None):
        self.rows = rows
        self.statuses = statuses or {r.trading_date: "OK" for r in rows}

    def gold_dates(self):
        return sorted({r.trading_date for r in self.rows})

    def recon_statuses(self, dates):
        return {d: self.statuses[d] for d in dates if d in self.statuses}

    def gold_rows(self, window):
        return [r for r in self.rows if r.trading_date in window.dates]


class FakeMirror:
    def __init__(self):
        self.store: dict[tuple[str, date], GoldDailyRow] = {}
        self.snapshot = 0

    def overwrite_window(self, window, rows):
        self.store = {
            k: v for k, v in self.store.items()
            if k[1] not in window.dates
        }
        for row in rows:
            self.store[(row.symbol, row.trading_date)] = row
        self.snapshot += 1
        return self.snapshot

    def read_window(self, window):
        return [v for k, v in self.store.items() if k[1] in window.dates]


class FakeLog:
    def __init__(self):
        self.records = []

    def record(self, record):
        self.records.append(record)


def test_select_window_takes_most_recent_trading_days():
    dates = [D0 + timedelta(days=i) for i in range(10)]
    window = select_window(dates, window_days=5)
    assert window.dates == tuple(dates[-5:])


def test_select_window_explicit_range_and_bad_range():
    dates = [D0 + timedelta(days=i) for i in range(10)]
    window = select_window(dates, start=D0, end=D0 + timedelta(days=2))
    assert len(window.dates) == 3
    with pytest.raises(ValueError):
        select_window(dates, start=D0 + timedelta(days=2), end=D0)
    with pytest.raises(PublishBlocked):
        select_window([], window_days=5)


def test_recon_gate_blocks_gap_missing_and_not_applicable():
    window = PublishWindow((D0,))
    check_recon_gate({D0: "OK"}, window)
    check_recon_gate({D0: "BACKFILLED"}, window)
    for statuses in ({D0: "GAP"}, {D0: "ERROR"}, {D0: "NOT_APPLICABLE"}, {}):
        with pytest.raises(PublishBlocked):
            check_recon_gate(statuses, window)


def test_publish_happy_path_and_idempotent_rerun():
    source, mirror, log = FakeSource(make_rows()), FakeMirror(), FakeLog()
    first = publish(source, mirror, run_log=log)
    second = publish(source, mirror, run_log=log)
    assert first.rows_published == 5  # default window of 7 available
    assert second.rows_published == 5
    assert len(mirror.store) == 5
    assert [r["status"] for r in log.records] == ["SUCCEEDED", "SUCCEEDED"]


def test_publish_late_correction_overwrites_window_only():
    rows = make_rows()
    source, mirror = FakeSource(rows), FakeMirror()
    publish(source, mirror)
    corrected = [
        make_row(r.trading_date, r.close + 100)
        if r.trading_date == rows[-1].trading_date else r
        for r in rows
    ]
    publish(FakeSource(corrected), mirror)
    latest = mirror.store[("^AXJO", rows[-1].trading_date)]
    assert latest.close == rows[-1].close + 100
    assert len(mirror.store) == 5


def test_publish_blocked_by_gap_logs_and_raises():
    rows = make_rows()
    statuses = {r.trading_date: "OK" for r in rows}
    statuses[rows[-1].trading_date] = "GAP"
    log = FakeLog()
    with pytest.raises(PublishBlocked):
        publish(FakeSource(rows, statuses), FakeMirror(), run_log=log)
    assert log.records[0]["status"] == "BLOCKED"


def test_reconcile_detects_mismatch_and_duplicates():
    rows = make_rows(3)
    reconcile(rows, list(rows))
    changed = [make_row(rows[0].trading_date, 1.0), *rows[1:]]
    with pytest.raises(PublishReconcileError):
        reconcile(rows, changed)
    with pytest.raises(PublishReconcileError):
        reconcile([*rows, rows[0]], rows)


def test_row_from_mapping_coerces_sql_api_strings():
    row = row_from_mapping({
        "symbol": "^AXJO",
        "trading_date": "2026-12-24",
        "open": "8700.5",
        "high": "8750.0",
        "low": "8680.0",
        "close": "8740.25",
        "volume": None,
        "volume_data_complete": "false",
        "bar_count": "50",
    })
    assert row.trading_date == date(2026, 12, 24)
    assert row.volume is None
    assert row.volume_data_complete is False
    assert row.bar_count == 50


def test_row_validation_rejects_bad_ohlc():
    with pytest.raises(ValueError):
        make_row(D0, close=float("nan")).validate()


# --- Real PyIceberg round-trip (local catalog, real Iceberg files) ---

def test_ensure_table_does_not_create_namespace_when_table_exists():
    # Regression 2026-12-31: unconditional create_namespace made Glue
    # attempt CreateDatabase on every scheduled publish; the
    # least-privilege publisher role has no glue:CreateDatabase, so
    # runs failed with AccessDeniedException even though asx_gold and
    # the table already existed.
    pytest.importorskip("pyiceberg")
    from asx_index.iceberg_mirror import PyIcebergMirror

    class Catalog:
        def load_table(self, identifier):
            return "TABLE"

        def create_namespace(self, namespace):
            raise AssertionError("create_namespace must not be called")

    mirror = PyIcebergMirror.__new__(PyIcebergMirror)
    mirror._catalog = Catalog()
    mirror._namespace = "asx_gold"
    mirror._table_name = "agg_daily_asx_index"
    mirror._location = None
    assert mirror._ensure_table() == "TABLE"


pyiceberg = pytest.importorskip("pyiceberg")
pytest.importorskip("pyarrow")


def test_pyiceberg_mirror_round_trip_idempotent(tmp_path):
    from pyiceberg.catalog import load_catalog

    from asx_index.iceberg_mirror import PyIcebergMirror

    catalog = load_catalog(
        "sandbox",
        type="sql", uri=f"sqlite:///{tmp_path}/catalog.db", warehouse=f"file://{tmp_path}/warehouse",
    )
    mirror = PyIcebergMirror(catalog)
    rows = make_rows(7)
    result = publish(FakeSource(rows), mirror)
    assert result.snapshot_id is not None
    assert mirror.read_all_dates() == [r.trading_date for r in rows[-5:]]

    # Rerun: same window, no duplicate rows, new snapshot.
    again = publish(FakeSource(rows), mirror)
    assert again.snapshot_id != result.snapshot_id
    window = PublishWindow(tuple(r.trading_date for r in rows[-5:]))
    assert len(mirror.read_window(window)) == 5

    # Older history outside the window survives a later publish.
    publish(FakeSource(rows), mirror, start=rows[0].trading_date,
            end=rows[1].trading_date)
    assert mirror.read_all_dates() == [r.trading_date for r in rows]
