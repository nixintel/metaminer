"""
Metaminer admin commands.

    python -m app.cli db upgrade            # apply migrations (deploy step)
    python -m app.cli create-admin --email you@example.com
        Creates an admin account (prompts for the password; --password-stdin reads
        it from stdin instead) and makes it the owner of every project created
        before accounts existed. There are no default credentials.

    python -m app.cli agent enrol --name NAME [--label L ...] [--hours 24]
        Prints a single-use enrolment token for a crawl agent, once. The agent swaps
        it for its own token when it registers.
    python -m app.cli agent list
    python -m app.cli agent drain NAME      # finish the current job, take no more
    python -m app.cli agent activate NAME   # undo drain
    python -m app.cli agent revoke NAME     # token stops working; its jobs go back to the queue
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


async def _with_db(fn):
    from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

    import app.models.registry  # noqa: F401
    from config import settings

    engine = create_async_engine(settings.DATABASE_URL)
    try:
        async with AsyncSession(engine, expire_on_commit=False) as db:
            result = await fn(db)
            await db.commit()
            return result
    finally:
        await engine.dispose()


def _agent(args) -> int:
    import asyncio

    from app.services import agent_service

    async def run(db):
        from sqlalchemy import select
        from app.models.agent import Agent

        if args.agent_command == "enrol":
            token = await agent_service.create_enrolment(db, args.name, args.label, args.hours)
            print(f"Enrolment token for agent {args.name!r} (single use, valid {args.hours} h):")
            print(token)
            print("Give it to the agent as METAMINER_ENROLMENT_TOKEN. It is not shown again.")
        elif args.agent_command == "list":
            agents = (await db.execute(select(Agent).order_by(Agent.name))).scalars().all()
            if not agents:
                print("No agents.")
            for a in agents:
                seen = a.last_seen_at.isoformat(timespec="seconds") if a.last_seen_at else "never"
                print(f"{a.name}\t{a.status}\tversion={a.version or '?'}\t"
                      f"capacity={a.capacity}\tlabels={','.join(a.labels) or '-'}\tlast_seen={seen}")
        else:
            status = {"drain": "draining", "activate": "active", "revoke": "revoked"}[args.agent_command]
            agent = await agent_service.set_status(db, args.name, status)
            print(f"Agent {agent.name!r} is now {agent.status}.")

    try:
        asyncio.run(_with_db(run))
    except agent_service.AgentError as e:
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

    admin = sub.add_parser("create-admin", help="create an admin account")
    admin.add_argument("--email", required=True)
    admin.add_argument("--password-stdin", action="store_true",
                       help="read the password from the first line of stdin")
    admin.set_defaults(func=_create_admin)

    agent = sub.add_parser("agent", help="crawl agents")
    agent_sub = agent.add_subparsers(dest="agent_command", required=True)
    enrol = agent_sub.add_parser("enrol", help="print a single-use enrolment token for a new agent")
    enrol.add_argument("--name", required=True)
    enrol.add_argument("--label", action="append", default=[],
                       help="a label jobs can require (repeatable)")
    enrol.add_argument("--hours", type=int, default=24, help="how long the token is valid")
    agent_sub.add_parser("list", help="list agents")
    for name, text in (("drain", "finish the current job and take no more"),
                       ("activate", "take jobs again after a drain"),
                       ("revoke", "disable the agent's token; its jobs go back to the queue")):
        cmd = agent_sub.add_parser(name, help=text)
        cmd.add_argument("name")
    agent.set_defaults(func=_agent)

    return parser


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
