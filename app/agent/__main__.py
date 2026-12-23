"""
Run the crawl agent.

    python -m app.agent            # run until SIGTERM
    python -m app.agent --check    # check settings and exiftool, then exit

Exit codes: 0 stopped cleanly, 2 bad settings or no exiftool, 3 the token was refused.
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import sys

from pydantic import ValidationError

from app.agent import VERSION


def _settings():
    from app.agent.settings import AgentSettings
    try:
        return AgentSettings()
    except ValidationError as e:
        for err in e.errors():
            name = "METAMINER_" + ".".join(str(p) for p in err["loc"])
            print(f"error: {name}: {err['msg']}", file=sys.stderr)
        return None


def _check(settings) -> int:
    from app.extraction.exiftool import get_exiftool_version
    exiftool = get_exiftool_version()
    print(f"metaminer-agent {VERSION}")
    print(f"api:      {settings.API_URL}")
    print(f"state:    {settings.STATE_DIR}")
    print(f"capacity: {settings.CAPACITY}")
    print(f"spool:    {settings.SPOOL_MAX_MB} MB")
    print(f"token:    {'set' if (settings.TOKEN or settings.token_file.is_file()) else 'not yet'}"
          f"{' (enrolment token given)' if settings.ENROLMENT_TOKEN else ''}")
    print(f"exiftool: {exiftool or 'NOT FOUND'}")
    return 0 if exiftool else 2


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m app.agent", description="Metaminer crawl agent")
    parser.add_argument("--check", action="store_true", help="check settings and exiftool, then exit")
    args = parser.parse_args(argv)

    settings = _settings()
    if settings is None:
        return 2
    logging.basicConfig(level=settings.LOG_LEVEL.upper(),
                        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
                        datefmt="%Y-%m-%dT%H:%M:%S", stream=sys.stdout)
    if args.check:
        return _check(settings)

    from app.agent.worker import main as run
    return asyncio.run(run(settings))


if __name__ == "__main__":
    sys.exit(main())
