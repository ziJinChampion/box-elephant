"""mcp servers

Revision ID: 31b576f0aaad
Revises: 2458faec0496
Create Date: 2026-12-08 14:40:16.774071
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "31b576f0aaad"
down_revision = "2458faec0496"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "mcp_servers",
        sa.Column("name", sa.String(), nullable=False),
        sa.Column("url", sa.String(), nullable=False),
        sa.Column("auth_type", sa.String(), nullable=False),
        sa.Column("headers_enc", sa.String(), nullable=True),
        sa.Column(
            "forward_rules",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
        ),
        sa.Column(
            "tool_catalog",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
        ),
        sa.Column("catalog_hash", sa.String(), nullable=True),
        sa.Column("status", sa.String(), server_default="unknown", nullable=False),
        sa.Column("last_error", sa.String(), nullable=True),
        sa.Column("last_refreshed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("archived_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("project_id", sa.Uuid(), nullable=False),
        sa.CheckConstraint(
            "auth_type IN ('none','static_headers','forward')",
            name=op.f("ck_mcp_servers_auth_type"),
        ),
        sa.CheckConstraint(
            "status IN ('unknown','ok','error')", name=op.f("ck_mcp_servers_status")
        ),
        sa.ForeignKeyConstraint(
            ["project_id"],
            ["projects.id"],
            name=op.f("fk_mcp_servers_project_id_projects"),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_mcp_servers")),
    )
    op.create_index(op.f("ix_mcp_servers_project_id"), "mcp_servers", ["project_id"], unique=False)
    op.create_index(
        "uq_mcp_servers_project_id_name_active",
        "mcp_servers",
        ["project_id", "name"],
        unique=True,
        postgresql_where=sa.text("archived_at IS NULL"),
    )


def downgrade() -> None:
    op.drop_index(
        "uq_mcp_servers_project_id_name_active",
        table_name="mcp_servers",
        postgresql_where=sa.text("archived_at IS NULL"),
    )
    op.drop_index(op.f("ix_mcp_servers_project_id"), table_name="mcp_servers")
    op.drop_table("mcp_servers")
