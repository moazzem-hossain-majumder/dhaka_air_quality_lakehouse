"""Measure query performance on the warehouse and write docs/benchmark.md.

Run after the pipeline has loaded data:  python scripts/benchmark.py
"""
import json
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from dhaka_aq.warehouse import db  # noqa: E402

OUT = Path(__file__).resolve().parents[1] / "docs" / "benchmark.md"


def explain_ms(sql: str) -> tuple[float, str]:
    with db.connect() as conn, conn.cursor() as cur:
        cur.execute("EXPLAIN (ANALYZE, FORMAT JSON) " + sql)
        plan = cur.fetchone()[0]
        plan = plan if isinstance(plan, list) else json.loads(plan)
        return plan[0]["Execution Time"], json.dumps(plan[0]["Plan"])


def best_of(sql: str, n: int = 3) -> float:
    return min(explain_ms(sql)[0] for _ in range(n))


def main() -> None:
    rows = int(db.fetch_df("SELECT count(*) AS c FROM dw.fact_air_quality_hourly")["c"].iloc[0])
    lines = [f"# Benchmark\n\nGenerated {datetime.now():%d %B %Y %H:%M}. Fact table rows: {rows:,}. Best of three runs, milliseconds.\n",
             "## Analytical queries\n"]
    for name, sql in db.named_queries().items():
        lines.append(f"- {name}: {best_of(sql):.1f} ms")

    daily_raw = """SELECT d.full_date, avg(f.pm25) FROM dw.fact_air_quality_hourly f
                   JOIN dw.dim_date d ON d.date_key = f.date_key GROUP BY d.full_date"""
    daily_mv = "SELECT full_date, avg(pm25_avg) FROM dw.mv_daily_station_aqi GROUP BY full_date"
    lines += ["\n## Materialized view\n",
              f"- Daily mean from the fact table: {best_of(daily_raw):.1f} ms",
              f"- Daily mean from dw.mv_daily_station_aqi: {best_of(daily_mv):.1f} ms"]

    pruned = "SELECT count(*) FROM dw.fact_air_quality_hourly WHERE observed_at_utc >= '2026-01-01' AND observed_at_utc < '2026-02-01'"
    _, plan = explain_ms(pruned)
    scanned = plan.count("fact_aq_")
    lines += ["\n## Partition pruning\n",
              f"- One month filter: {best_of(pruned):.1f} ms, yearly partitions touched in the plan: {scanned}"]

    unhealthy = "SELECT count(*) FROM dw.fact_air_quality_hourly WHERE aqi_pm25 >= 151"
    with_idx = best_of(unhealthy)
    with db.connect() as conn, conn.cursor() as cur:
        cur.execute("DROP INDEX IF EXISTS dw.idx_fact_unhealthy")
    without = best_of(unhealthy)
    db.run_sql_file("05_optimization.sql")
    lines += ["\n## Partial index on unhealthy hours\n",
              f"- With index: {with_idx:.1f} ms", f"- Without index: {without:.1f} ms"]

    OUT.write_text("\n".join(lines) + "\n")
    print(f"wrote {OUT}")


if __name__ == "__main__":
    main()
