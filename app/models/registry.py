"""Import every model module so all tables are registered on Base.metadata.

Used by Alembic (migrations/env.py) and anything else that needs the full schema.
Add new model modules here.
"""
import app.models.user  # noqa: F401
import app.models.project  # noqa: F401
import app.models.task  # noqa: F401
import app.models.file_submission  # noqa: F401
import app.models.metadata_record  # noqa: F401
import app.models.log_entry  # noqa: F401
import app.models.scheduled_crawl  # noqa: F401
import app.models.scheduled_telegram_scrape  # noqa: F401
import app.models.telegram_credentials  # noqa: F401
import app.models.filter_criteria  # noqa: F401
import app.models.filter_group  # noqa: F401
import app.models.metadata_filter_match  # noqa: F401
import app.models.app_setting  # noqa: F401
import app.models.agent  # noqa: F401
import app.models.crawl_job  # noqa: F401
