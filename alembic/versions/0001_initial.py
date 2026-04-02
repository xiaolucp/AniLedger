"""initial schema - all tables

Revision ID: 0001
Revises:
Create Date: 2026-04-01
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

revision: str = "0001"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "raw_anime",
        sa.Column("mal_id", sa.Integer, primary_key=True),
        sa.Column("row_index", sa.Integer, nullable=False, unique=True),
        sa.Column("title", sa.Text, nullable=False),
        sa.Column("title_japanese", sa.Text),
        sa.Column("title_english", sa.Text),
        sa.Column("score", sa.Float),
        sa.Column("episodes", sa.Integer),
        sa.Column("aired_year", sa.Integer),
        sa.Column("genres", sa.Text),
        sa.Column("studios", sa.Text),
        sa.Column("status", sa.Text, server_default="pending"),
        sa.Column("quality_flags", sa.Text),
        sa.Column("fetch_run_id", sa.Text),
        sa.Column("validate_run_id", sa.Text),
        sa.Column("fetched_at", sa.Text, nullable=False),
        sa.Column("updated_at", sa.Text, nullable=False),
    )

    op.create_table(
        "rejected_anime",
        sa.Column("mal_id", sa.Integer, primary_key=True),
        sa.Column("reject_reason", sa.Text, nullable=False),
        sa.Column("raw_data", sa.Text, nullable=False),
        sa.Column("validate_run_id", sa.Text),
        sa.Column("rejected_at", sa.Text, nullable=False),
    )

    op.create_table(
        "wikidata_cache",
        sa.Column("wd_id", sa.Text, primary_key=True),
        sa.Column("wd_label_en", sa.Text),
        sa.Column("wd_label_ja", sa.Text),
        sa.Column("mal_id_wd", sa.Text),
        sa.Column("start_year", sa.Integer),
        sa.Column("cached_at", sa.Text, nullable=False),
    )

    op.create_table(
        "anime_matches",
        sa.Column("mal_id", sa.Integer, primary_key=True),
        sa.Column("wd_id", sa.Text, primary_key=True),
        sa.Column("match_status", sa.Text, nullable=False),
        sa.Column("match_method", sa.Text),
        sa.Column("confidence", sa.Float, server_default="0.0"),
        sa.Column("rank", sa.Integer, server_default="1"),
        sa.Column("matched_at", sa.Text, nullable=False),
        sa.Column("run_id", sa.Text, nullable=False),
    )


def downgrade() -> None:
    op.drop_table("anime_matches")
    op.drop_table("wikidata_cache")
    op.drop_table("rejected_anime")
    op.drop_table("raw_anime")
