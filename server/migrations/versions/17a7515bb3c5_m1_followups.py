"""m1 followups

Revision ID: 17a7515bb3c5
Revises: 7863fcfae96c
Create Date: 2026-12-08 13:55:01.342114
"""

from alembic import op

revision = "17a7515bb3c5"
down_revision = "7863fcfae96c"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # alembic autogenerate does not detect CHECK constraints; added by hand.
    op.create_check_constraint(op.f("ck_invites_role"), "invites", "role IN ('owner','member')")
    op.create_index(op.f("ix_invites_org_id"), "invites", ["org_id"], unique=False)
    op.create_index(op.f("ix_memberships_user_id"), "memberships", ["user_id"], unique=False)
    op.create_index(op.f("ix_sessions_user_id"), "sessions", ["user_id"], unique=False)


def downgrade() -> None:
    op.drop_index(op.f("ix_sessions_user_id"), table_name="sessions")
    op.drop_index(op.f("ix_memberships_user_id"), table_name="memberships")
    op.drop_index(op.f("ix_invites_org_id"), table_name="invites")
    op.drop_constraint(op.f("ck_invites_role"), "invites", type_="check")
