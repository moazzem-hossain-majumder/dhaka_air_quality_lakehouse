from pathlib import Path

import pglast
import pytest

SQL_DIR = Path(__file__).resolve().parents[1] / "sql"


@pytest.mark.parametrize("path", sorted(SQL_DIR.glob("*.sql")), ids=lambda p: p.name)
def test_sql_parses_as_postgres(path):
    pglast.parse_sql(path.read_text())
