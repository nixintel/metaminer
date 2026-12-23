"""Crawl agents and their jobs

- agents, agent_enrolments: crawl agents and the single-use tokens that enrol them.
- crawl_jobs: one row per start URL of a crawl run by agents, with its lease. A
  partial unique index allows one leased job per host.
- agent_results: a receipt per result, unique on (job_id, result_key), so a batch
  sent twice is saved once.
- agent_uploads: retained files agents were told where to upload.

Revision ID: 0004
Revises: 0003
Create Date: 2026-12-23
"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql


revision = '0004'
down_revision = '0003'
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        'agents',
        sa.Column('id', sa.Integer(), autoincrement=True, nullable=False),
        sa.Column('name', sa.String(length=64), nullable=False),
        sa.Column('token_hash', sa.String(length=64), nullable=False),
        sa.Column('status', sa.String(length=16), nullable=False),
        sa.Column('labels', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column('version', sa.String(length=64), nullable=True),
        sa.Column('capacity', sa.Integer(), nullable=False),
        sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
        sa.Column('last_seen_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('revoked_at', sa.DateTime(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint('id'),
        sa.UniqueConstraint('name', name='agents_name_key'),
        sa.UniqueConstraint('token_hash', name='agents_token_hash_key'),
    )
    op.create_table(
        'agent_enrolments',
        sa.Column('id', sa.Integer(), autoincrement=True, nullable=False),
        sa.Column('name', sa.String(length=64), nullable=False),
        sa.Column('token_hash', sa.String(length=64), nullable=False),
        sa.Column('labels', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
        sa.Column('expires_at', sa.DateTime(timezone=True), nullable=False),
        sa.Column('used_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('agent_id', sa.Integer(), nullable=True),
        sa.ForeignKeyConstraint(['agent_id'], ['agents.id'], ondelete='SET NULL',
                                name='fk_agent_enrolments_agent_id'),
        sa.PrimaryKeyConstraint('id'),
        sa.UniqueConstraint('token_hash', name='agent_enrolments_token_hash_key'),
    )
    op.create_table(
        'crawl_jobs',
        sa.Column('id', sa.Integer(), autoincrement=True, nullable=False),
        sa.Column('task_id', sa.Integer(), nullable=False),
        sa.Column('url', sa.Text(), nullable=False),
        sa.Column('host', sa.String(length=255), nullable=False),
        sa.Column('options', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column('required_labels', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column('status', sa.String(length=16), nullable=False),
        sa.Column('agent_id', sa.Integer(), nullable=True),
        sa.Column('lease_id', sa.String(length=32), nullable=True),
        sa.Column('lease_expires_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('cancel_requested', sa.Boolean(), nullable=False),
        sa.Column('attempt', sa.Integer(), nullable=False),
        sa.Column('max_attempts', sa.Integer(), nullable=False),
        sa.Column('files_seen', sa.Integer(), nullable=False),
        sa.Column('failure_count', sa.Integer(), nullable=False),
        sa.Column('failed_urls', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column('processed', sa.Integer(), nullable=False),
        sa.Column('skipped', sa.Integer(), nullable=False),
        sa.Column('errors', sa.Integer(), nullable=False),
        sa.Column('error', sa.Text(), nullable=True),
        sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
        sa.Column('started_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('finished_at', sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(['task_id'], ['tasks.id'], ondelete='CASCADE',
                                name='fk_crawl_jobs_task_id'),
        sa.ForeignKeyConstraint(['agent_id'], ['agents.id'], ondelete='SET NULL',
                                name='fk_crawl_jobs_agent_id'),
        sa.PrimaryKeyConstraint('id'),
    )
    op.create_index('ix_crawl_jobs_task_id', 'crawl_jobs', ['task_id'])
    op.create_index('ix_crawl_jobs_status', 'crawl_jobs', ['status'])
    op.create_index('uq_crawl_jobs_leased_host', 'crawl_jobs', ['host'], unique=True,
                    postgresql_where=sa.text("status = 'leased'"))
    op.create_table(
        'agent_results',
        sa.Column('id', sa.Integer(), autoincrement=True, nullable=False),
        sa.Column('job_id', sa.Integer(), nullable=False),
        sa.Column('result_key', sa.String(length=64), nullable=False),
        sa.Column('outcome', sa.String(length=16), nullable=False),
        sa.Column('submission_id', sa.Integer(), nullable=True),
        sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(['job_id'], ['crawl_jobs.id'], ondelete='CASCADE',
                                name='fk_agent_results_job_id'),
        sa.ForeignKeyConstraint(['submission_id'], ['file_submissions.id'], ondelete='SET NULL',
                                name='fk_agent_results_submission_id'),
        sa.PrimaryKeyConstraint('id'),
        sa.UniqueConstraint('job_id', 'result_key', name='uq_agent_results_job_key'),
    )
    op.create_table(
        'agent_uploads',
        sa.Column('id', sa.String(length=32), nullable=False),
        sa.Column('job_id', sa.Integer(), nullable=False),
        sa.Column('sha256', sa.String(length=64), nullable=False),
        sa.Column('file_name', sa.String(length=512), nullable=False),
        sa.Column('size', sa.Integer(), nullable=False),
        sa.Column('storage', sa.String(length=8), nullable=False),
        sa.Column('ref', sa.Text(), nullable=True),
        sa.Column('received', sa.Boolean(), nullable=False),
        sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(['job_id'], ['crawl_jobs.id'], ondelete='CASCADE',
                                name='fk_agent_uploads_job_id'),
        sa.PrimaryKeyConstraint('id'),
    )
    op.create_index('ix_agent_uploads_job_id', 'agent_uploads', ['job_id'])


def downgrade() -> None:
    op.drop_table('agent_uploads')
    op.drop_table('agent_results')
    op.drop_table('crawl_jobs')
    op.drop_table('agent_enrolments')
    op.drop_table('agents')
