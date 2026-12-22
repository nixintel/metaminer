"""Users, login sessions, project members and ownership

- users, user_sessions, project_members (at most one owner per project).
- projects.owner_id. Project names become unique per owner instead of globally.
  Existing projects keep owner_id NULL until `python -m app.cli create-admin`
  assigns them to the first admin.
- created_by_user_id on tasks and on both schedule tables, so editors can be
  limited to deleting metadata from work they started.

Revision ID: 0002
Revises: 0001
Create Date: 2026-12-22
"""
from alembic import op
import sqlalchemy as sa


revision = '0002'
down_revision = '0001'
branch_labels = None
depends_on = None

_CREATED_BY_TABLES = ("tasks", "scheduled_crawls", "scheduled_telegram_scrapes")


def upgrade() -> None:
    op.create_table(
        'users',
        sa.Column('id', sa.Integer(), autoincrement=True, nullable=False),
        sa.Column('email', sa.String(length=320), nullable=False),
        sa.Column('password_hash', sa.Text(), nullable=True),
        sa.Column('role', sa.String(length=10), server_default='user', nullable=False),
        sa.Column('is_active', sa.Boolean(), server_default=sa.text('true'), nullable=False),
        sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
        sa.Column('updated_at', sa.DateTime(timezone=True), nullable=False),
        sa.Column('last_login_at', sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint("role IN ('admin', 'user')", name='ck_users_role'),
        sa.PrimaryKeyConstraint('id'),
        sa.UniqueConstraint('email', name='users_email_key'),
    )
    op.create_table(
        'user_sessions',
        sa.Column('id', sa.Integer(), autoincrement=True, nullable=False),
        sa.Column('user_id', sa.Integer(), nullable=False),
        sa.Column('token_hash', sa.String(length=64), nullable=False),
        sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
        sa.Column('expires_at', sa.DateTime(timezone=True), nullable=False),
        sa.Column('revoked_at', sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(['user_id'], ['users.id'], ondelete='CASCADE',
                                name='fk_user_sessions_user_id'),
        sa.PrimaryKeyConstraint('id'),
        sa.UniqueConstraint('token_hash', name='user_sessions_token_hash_key'),
    )
    op.create_index('ix_user_sessions_user_id', 'user_sessions', ['user_id'])

    op.create_table(
        'project_members',
        sa.Column('project_id', sa.Integer(), nullable=False),
        sa.Column('user_id', sa.Integer(), nullable=False),
        sa.Column('role', sa.String(length=10), nullable=False),
        sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint("role IN ('owner', 'editor', 'viewer')", name='ck_project_members_role'),
        sa.ForeignKeyConstraint(['project_id'], ['projects.id'], ondelete='CASCADE',
                                name='fk_project_members_project_id'),
        sa.ForeignKeyConstraint(['user_id'], ['users.id'], ondelete='CASCADE',
                                name='fk_project_members_user_id'),
        sa.PrimaryKeyConstraint('project_id', 'user_id'),
    )
    op.create_index('ix_project_members_user_id', 'project_members', ['user_id'])
    op.create_index('uq_project_members_one_owner', 'project_members', ['project_id'],
                    unique=True, postgresql_where=sa.text("role = 'owner'"))

    op.add_column('projects', sa.Column('owner_id', sa.Integer(), nullable=True))
    op.create_foreign_key('fk_projects_owner_id', 'projects', 'users', ['owner_id'], ['id'])
    op.drop_constraint('projects_name_key', 'projects', type_='unique')
    op.create_unique_constraint('uq_projects_owner_name', 'projects', ['owner_id', 'name'])

    for table in _CREATED_BY_TABLES:
        op.add_column(table, sa.Column('created_by_user_id', sa.Integer(), nullable=True))
        op.create_foreign_key(f'fk_{table}_created_by_user_id', table, 'users',
                              ['created_by_user_id'], ['id'], ondelete='SET NULL')


def downgrade() -> None:
    for table in _CREATED_BY_TABLES:
        op.drop_constraint(f'fk_{table}_created_by_user_id', table, type_='foreignkey')
        op.drop_column(table, 'created_by_user_id')

    # Fails if two owners now have projects with the same name; rename them first.
    op.drop_constraint('uq_projects_owner_name', 'projects', type_='unique')
    op.create_unique_constraint('projects_name_key', 'projects', ['name'])
    op.drop_constraint('fk_projects_owner_id', 'projects', type_='foreignkey')
    op.drop_column('projects', 'owner_id')

    op.drop_table('project_members')
    op.drop_table('user_sessions')
    op.drop_table('users')
