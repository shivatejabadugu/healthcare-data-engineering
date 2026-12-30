"""Pin docs/performance.md to the DDL and maintenance plan.

Every Delta table's layout claim in the doc — bronze partitioning,
each ZORDER key, pmpm's plain OPTIMIZE — must match sql/delta, so
the tuning reasoning cannot drift from the statements it explains.
"""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOC = (ROOT / "docs" / "performance.md").read_text(encoding="utf-8")
MAINTENANCE = (ROOT / "sql" / "delta" / "04_maintenance.sql").read_text(
    encoding="utf-8"
)


def _short(table: str) -> str:
    return table.removeprefix("healthcare.")


def test_every_maintenance_table_and_zorder_key_is_documented():
    optimize = re.findall(
        r"OPTIMIZE (healthcare\.[a-z0-9_]+\.[a-z0-9_]+)(?: ZORDER BY \(([^)]+)\))?;",
        MAINTENANCE,
    )
    assert len(optimize) == 7, optimize
    for table, zorder in optimize:
        assert f"`{_short(table)}`" in DOC, f"{table} missing from doc"
        if zorder:
            assert f"({zorder})" in DOC, f"ZORDER {zorder} for {table} undocumented"


def test_pmpm_plain_optimize_is_documented():
    assert "OPTIMIZE healthcare.gold.pmpm;" in MAINTENANCE
    assert "plain OPTIMIZE, no ZORDER" in DOC


def test_bronze_partitioning_matches_ddl():
    ddl = (ROOT / "sql" / "delta" / "01_bronze.sql").read_text(encoding="utf-8")
    match = re.search(r"PARTITIONED BY \(([^)]+)\)", ddl)
    assert match, "bronze DDL lost its PARTITIONED BY"
    assert f"PARTITIONED BY ({match.group(1)})" in DOC
    # Silver/gold DDL must stay unpartitioned while the doc says so.
    for name in ("02_silver.sql", "03_gold.sql"):
        text = (ROOT / "sql" / "delta" / name).read_text(encoding="utf-8")
        assert "PARTITIONED BY" not in text, name


def test_liquid_clustering_assessment_present():
    for needle in (
        "## Liquid clustering assessment",
        "CLUSTER BY",
        "adopt liquid clustering for new",
        "Migration triggers",
        "No table is migrated in this commit",
    ):
        assert needle in DOC, needle


def test_readme_roadmap_and_link():
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert "- [x] Performance tuning notes" in readme
    assert "docs/performance.md" in readme
