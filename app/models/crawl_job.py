from datetime import datetime, timezone

from sqlalchemy import Boolean, DateTime, ForeignKey, Index, Integer, String, Text, UniqueConstraint, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.database import Base


def _now():
    return datetime.now(timezone.utc)


class CrawlJob(Base):
    """One start URL of a crawl task, run by a crawl agent.

    queued -> leased -> completed | failed | cancelled. A leased job whose lease
    runs out goes back to queued until it has used max_attempts.
    """
    __tablename__ = "crawl_jobs"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    task_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("tasks.id", ondelete="CASCADE", name="fk_crawl_jobs_task_id"),
        nullable=False,
    )
    url: Mapped[str] = mapped_column(Text, nullable=False)
    host: Mapped[str] = mapped_column(String(255), nullable=False)
    options: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    required_labels: Mapped[list] = mapped_column(JSONB, nullable=False, default=list)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="queued")
    agent_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("agents.id", ondelete="SET NULL", name="fk_crawl_jobs_agent_id"),
        nullable=True,
    )
    lease_id: Mapped[str | None] = mapped_column(String(32), nullable=True)
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    cancel_requested: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    attempt: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    max_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=3)
    # Reported by the agent, for the current attempt.
    files_seen: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    failure_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    failed_urls: Mapped[list] = mapped_column(JSONB, nullable=False, default=list)
    # Counted here as results arrive, across attempts (receipts stop repeats).
    processed: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    skipped: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    errors: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    error: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_now, nullable=False)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    __table_args__ = (
        Index("ix_crawl_jobs_task_id", "task_id"),
        Index("ix_crawl_jobs_status", "status"),
        # One active job per site across all agents, so DOWNLOAD_DELAY still means
        # something to the site.
        Index("uq_crawl_jobs_leased_host", "host", unique=True,
              postgresql_where=text("status = 'leased'")),
    )


class AgentResult(Base):
    """A receipt for one result an agent sent, so a repeat is saved once.

    result_key is derived from the source URL and the content hash, so it is the
    same on every attempt of the job.
    """
    __tablename__ = "agent_results"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    job_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("crawl_jobs.id", ondelete="CASCADE", name="fk_agent_results_job_id"),
        nullable=False,
    )
    result_key: Mapped[str] = mapped_column(String(64), nullable=False)
    outcome: Mapped[str] = mapped_column(String(16), nullable=False)  # processed | skipped | error
    submission_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("file_submissions.id", ondelete="SET NULL",
                            name="fk_agent_results_submission_id"),
        nullable=True,
    )
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_now, nullable=False)

    __table_args__ = (UniqueConstraint("job_id", "result_key", name="uq_agent_results_job_key"),)


class AgentUpload(Base):
    """A retained file an agent was told where to upload, for a result to refer to."""
    __tablename__ = "agent_uploads"

    id: Mapped[str] = mapped_column(String(32), primary_key=True)
    job_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("crawl_jobs.id", ondelete="CASCADE", name="fk_agent_uploads_job_id"),
        nullable=False,
    )
    sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    file_name: Mapped[str] = mapped_column(String(512), nullable=False)
    size: Mapped[int] = mapped_column(Integer, nullable=False)
    storage: Mapped[str] = mapped_column(String(8), nullable=False)  # local | s3
    ref: Mapped[str | None] = mapped_column(Text, nullable=True)     # s3 ref, or the staged path
    received: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_now, nullable=False)

    __table_args__ = (Index("ix_agent_uploads_job_id", "job_id"),)
