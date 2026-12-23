from celery import Celery
from celery.signals import task_prerun, worker_process_init
from kombu import Queue
from config import settings

# Import every model so SQLAlchemy's mapper registry is complete in worker processes
# (workers don't import app.main, where the API registers them). Without this, relationships
# that reference a class by name (e.g. MetadataRecord.filter_matches -> "MetadataFilterMatch")
# fail to configure on first query.
import app.models.project          # noqa: E402,F401
import app.models.task             # noqa: E402,F401
import app.models.file_submission  # noqa: E402,F401
import app.models.metadata_record  # noqa: E402,F401
import app.models.metadata_filter_match  # noqa: E402,F401
import app.models.filter_criteria  # noqa: E402,F401
import app.models.filter_group     # noqa: E402,F401
import app.models.log_entry        # noqa: E402,F401
import app.models.scheduled_crawl  # noqa: E402,F401
import app.models.scheduled_telegram_scrape  # noqa: E402,F401
import app.models.telegram_credentials  # noqa: E402,F401


@worker_process_init.connect
def init_worker_logging(**kwargs):
    from app.services.runtime_settings import refresh_for_task
    from app.utils.logging_config import configure_logging
    refresh_for_task()  # the panel's log settings apply from the start
    configure_logging(enable_db_handler=False)


@task_prerun.connect
def load_panel_settings(**kwargs):
    # Settings changed in the admin panel reach a worker before its next task.
    from app.services.runtime_settings import refresh_for_task
    refresh_for_task()

celery_app = Celery(
    "metaminer",
    broker=settings.REDIS_URL,
    backend=settings.CELERY_RESULT_BACKEND,
    include=[
        "app.workers.manual_tasks",
        "app.workers.crawl_tasks",
        "app.workers.telegram_tasks",
        "app.workers.maintenance_tasks",
        "app.workers.filter_tasks",
    ],
)

celery_app.conf.update(
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    timezone="UTC",
    enable_utc=True,
    task_track_started=True,
    task_acks_late=True,             # Acknowledge only after completion — re-queues on worker crash
    task_reject_on_worker_lost=True, # Return message to queue if the worker process is killed
    worker_prefetch_multiplier=1,  # One task at a time per worker slot (long-running tasks)
    worker_heartbeat_timeout=300,  # solo pool blocks heartbeats during crawl; suppress false drift warnings

    # --- Queue definitions ---
    # manual:      file metadata extraction (prefork workers, CPU/IO parallel)
    # crawl:       web crawling via Scrapy (solo workers, one crawl per process)
    # telegram:    Telegram channel scraping via Telethon (solo workers)
    # maintenance: periodic housekeeping (runs on manual workers, lightweight)
    task_queues=(
        Queue("manual"),
        Queue("crawl"),
        Queue("telegram"),
        Queue("maintenance"),
    ),
    task_default_queue="manual",

    # Explicit routing so task dispatch never relies on caller remembering the queue name
    task_routes={
        "metaminer.manual_task":                            {"queue": "manual"},
        "metaminer.filter_backfill":                        {"queue": "manual"},
        "metaminer.crawl_task":                             {"queue": "crawl"},
        "metaminer.telegram_task":                          {"queue": "telegram"},
        "metaminer.purge_old_logs":                         {"queue": "maintenance"},
        "metaminer.cleanup_temp_files":                     {"queue": "maintenance"},
        "metaminer.dispatch_scheduled_crawls":              {"queue": "maintenance"},
        "metaminer.requeue_expired_agent_jobs":             {"queue": "maintenance"},
        "metaminer.dispatch_scheduled_telegram_scrapes":    {"queue": "maintenance"},
    },

    beat_schedule={
        "dispatch-scheduled-crawls": {
            "task": "metaminer.dispatch_scheduled_crawls",
            "schedule": 60,  # every minute — checks for due scheduled crawls
        },
        "dispatch-scheduled-telegram-scrapes": {
            "task": "metaminer.dispatch_scheduled_telegram_scrapes",
            "schedule": 60,  # every minute — checks for due scheduled telegram scrapes
        },
        "requeue-expired-agent-jobs": {
            "task": "metaminer.requeue_expired_agent_jobs",
            "schedule": 60,  # every minute — jobs whose agent stopped heartbeating
        },
        "purge-old-logs-daily": {
            "task": "metaminer.purge_old_logs",
            "schedule": 86400,  # every 24 hours
        },
        "cleanup-temp-files-hourly": {
            "task": "metaminer.cleanup_temp_files",
            "schedule": 3600,  # every hour
        },
    },
)
