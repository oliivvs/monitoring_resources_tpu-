"""Добавить правила проверки содержимого и параметры измерений без переноса истории."""
from alembic import op

revision = "007_probe_details"
down_revision = "006_resource_external_ids"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Добавление nullable-колонок сохраняет ID версий, внешние ключи и очередь.
    op.execute("ALTER TABLE resource_config_versions ADD COLUMN required_text TEXT")
    op.execute("""
        ALTER TABLE resource_config_versions ADD COLUMN forbidden_text_json TEXT
        CHECK (forbidden_text_json IS NULL OR
            (json_valid(forbidden_text_json) AND json_type(forbidden_text_json) = 'array'))
    """)
    for name in ("headers_ms", "connect_ms"):
        op.execute(f"""
            ALTER TABLE check_results ADD COLUMN {name} REAL
            CHECK ({name} IS NULL OR (typeof({name}) = 'real' AND {name} >= 0))
        """)
    op.execute("""
        ALTER TABLE check_results ADD COLUMN error_kind TEXT
        CHECK (error_kind IS NULL OR (success = 0 AND error_kind IN
            ('dns','connect','tls','timeout','http_status','content','body_format','network','other')))
    """)


def downgrade() -> None:
    for name in ("error_kind", "connect_ms", "headers_ms"):
        op.execute(f"ALTER TABLE check_results DROP COLUMN {name}")
    op.execute("ALTER TABLE resource_config_versions DROP COLUMN forbidden_text_json")
    op.execute("ALTER TABLE resource_config_versions DROP COLUMN required_text")
