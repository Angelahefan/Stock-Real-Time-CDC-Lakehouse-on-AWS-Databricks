"""ASX 200 5-minute index ingestion: Yahoo Finance (yfinance) -> Kafka.

Phase 1: STUB ONLY. This file is REGENERATED in Phase 2 — do not implement
fetching or publishing here, and do not run it yet.

Kafka bootstrap address comes from the environment variable
KAFKA_BOOTSTRAP_SERVERS (local dev default: localhost:9092). No credentials
are stored in this file. The producer uses confluent-kafka.
"""

from __future__ import annotations

import argparse
import os
import sys

DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092"


def get_bootstrap_servers() -> str:
    """Return the Kafka bootstrap address from the environment."""
    return os.environ.get("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP_SERVERS)


def main(argv: list[str] | None = None) -> int:
    """Thin CLI entrypoint. TODO: regenerate in Phase 2."""
    parser = argparse.ArgumentParser(
        description="ASX 200 5-minute index ingestion (stub — Phase 2)"
    )
    parser.add_argument("--dry-run", action="store_true", help="Print only, send nothing")
    parser.add_argument("--replay", action="store_true", help="Replay the last 5 days")
    parser.parse_args(argv)
    print(
        "intraday_index_ingest.py is a Phase 1 stub and will be regenerated "
        "in Phase 2. Bootstrap servers: "
        f"{get_bootstrap_servers()}",
        file=sys.stderr,
    )
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
