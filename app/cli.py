"""
Metaminer admin commands.

    python -m app.cli db upgrade            # apply migrations (deploy step)
"""
from __future__ import annotations

import argparse
import logging
import sys


def _db_upgrade(args) -> int:
    from app.db_migrate import MigrationError, upgrade

    try:
        upgrade()
    except MigrationError as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m app.cli", description="Metaminer admin commands")
    sub = parser.add_subparsers(dest="command", required=True)

    db = sub.add_parser("db", help="database commands")
    db_sub = db.add_subparsers(dest="db_command", required=True)
    db_sub.add_parser("upgrade", help="apply migrations, including pre-Alembic catch-up").set_defaults(
        func=_db_upgrade)

    return parser


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
