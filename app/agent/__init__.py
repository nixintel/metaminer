"""
The Metaminer crawl agent: claims crawl jobs from the central API, crawls, extracts
metadata locally, and sends the results back. Run it with `python -m app.agent`.

It uses only app.agent, app.crawler and app.extraction: no database, Redis, Celery
or server config (tests/unit/test_agent_boundary.py checks this).
"""
VERSION = "0.1.0"
