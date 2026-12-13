"""Внешние идентификаторы ресурсов по источникам и окружениям."""

from alembic import op

revision = "006_resource_external_ids"
down_revision = "005_source_sequence"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        CREATE TABLE resource_external_ids (
            id INTEGER PRIMARY KEY,
            resource_id TEXT NOT NULL REFERENCES resources(id),
            guid TEXT NOT NULL CHECK (length(trim(guid)) BETWEEN 1 AND 255),
            source_type_id INTEGER NOT NULL
                CHECK (typeof(source_type_id) = 'integer' AND source_type_id > 0),
            is_primary INTEGER NOT NULL DEFAULT 0 CHECK (is_primary IN (0, 1)),
            kontur TEXT NOT NULL CHECK (kontur IN ('dev', 'prod')),
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            UNIQUE (source_type_id, guid, kontur)
        )
    """)
    op.execute("""
        CREATE UNIQUE INDEX uq_external_id_primary
        ON resource_external_ids (resource_id, source_type_id, kontur)
        WHERE is_primary = 1
    """)


def downgrade() -> None:
    op.execute("DROP TABLE resource_external_ids")
