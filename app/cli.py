"""
Metaminer admin commands.

    python -m app.cli db upgrade            # apply migrations (deploy step)
    python -m app.cli create-admin --email you@example.com
        Creates an admin account (prompts for the password; --password-stdin reads
        it from stdin instead) and makes it the owner of every project created
        before accounts existed. There are no default credentials.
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


async def _create_admin_async(email: str, password: str) -> tuple[int, int]:
    from sqlalchemy import select
    from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

    import app.models.registry  # noqa: F401
    from app.models.user import User
    from app.services import auth_service
    from config import settings

    engine = create_async_engine(settings.DATABASE_URL)
    try:
        async with AsyncSession(engine, expire_on_commit=False) as db:
            email = auth_service.normalise_email(email)
            if (await db.execute(select(User).where(User.email == email))).scalar_one_or_none():
                raise ValueError(f"a user with email {email} already exists")
            user = await auth_service.create_user(db, email, password, role="admin")
            claimed = await auth_service.claim_unowned_projects(db, user)
            await db.commit()
            return user.id, claimed
    finally:
        await engine.dispose()


def _create_admin(args) -> int:
    import asyncio
    import getpass

    from app.services.auth_service import PasswordPolicyError, check_password_policy

    if args.password_stdin:
        password = sys.stdin.readline().rstrip("\r\n")
    else:
        password = getpass.getpass("Password: ")
        if getpass.getpass("Repeat password: ") != password:
            print("error: passwords do not match", file=sys.stderr)
            return 1
    try:
        check_password_policy(password)
        user_id, claimed = asyncio.run(_create_admin_async(args.email, password))
    except (PasswordPolicyError, ValueError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    print(f"Created admin user #{user_id} ({args.email.strip().lower()}).")
    if claimed:
        print(f"Assigned {claimed} existing project(s) to this admin as owner.")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m app.cli", description="Metaminer admin commands")
    sub = parser.add_subparsers(dest="command", required=True)

    db = sub.add_parser("db", help="database commands")
    db_sub = db.add_subparsers(dest="db_command", required=True)
    db_sub.add_parser("upgrade", help="apply migrations, including pre-Alembic catch-up").set_defaults(
        func=_db_upgrade)

    admin = sub.add_parser("create-admin", help="create an admin account")
    admin.add_argument("--email", required=True)
    admin.add_argument("--password-stdin", action="store_true",
                       help="read the password from the first line of stdin")
    admin.set_defaults(func=_create_admin)

    return parser


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
