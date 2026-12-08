"""add notification request hash

Revision ID: 99fb0b1a7bce
Revises: 9c4540d88c4d
Create Date: 2026-12-08 12:12:49.386846

"""

import hashlib
import json
from typing import Sequence, Union

import sqlalchemy as sa

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "99fb0b1a7bce"
down_revision: Union[str, Sequence[str], None] = "9c4540d88c4d"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # Step 1: Add the column as nullable
    op.add_column(
        "notifications",
        sa.Column(
            "request_hash",
            sa.Text(),
            nullable=True,
        ),
    )

    # Step 2: Read existing notifications
    connection = op.get_bind()

    rows = (
        connection.execute(
            sa.text(
                """
            SELECT id, user_id, channel, priority,
                   template, payload
            FROM notifications
            """
            )
        )
        .mappings()
        .all()
    )

    # Step 3: Calculate and store the hash
    for row in rows:
        data = {
            "user_id": row["user_id"],
            "channel": row["channel"],
            "priority": row["priority"],
            "template": row["template"],
            "payload": row["payload"],
        }

        serialized = json.dumps(
            data,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )

        request_hash = hashlib.sha256(serialized.encode("utf-8")).hexdigest()

        connection.execute(
            sa.text(
                """
                UPDATE notifications
                SET request_hash = :request_hash
                WHERE id = :id
                """
            ),
            {
                "request_hash": request_hash,
                "id": row["id"],
            },
        )

    # Step 4: Enforce NOT NULL
    op.alter_column(
        "notifications",
        "request_hash",
        existing_type=sa.Text(),
        nullable=False,
    )


def downgrade() -> None:
    op.drop_column("notifications", "request_hash")
