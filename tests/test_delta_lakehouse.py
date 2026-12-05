"""
Unit & Integration Tests for Delta Lakehouse (Open Table Format).
Covers:
- Migrated Silver & Gold Delta Tables (`_delta_log`) integrity
- Incremental ACID MERGE (Upsert: update existing + insert new)
- Schema Evolution (`merge_schema=True`)
- Time Travel (`versionAsOf`) and `RESTORE` rollback
- Small Files Compaction (`OPTIMIZE` + `Z-ORDER`)
- Benchmark report artifact verification
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from src.spark_jobs.delta_lakehouse import (
    compact_and_optimize_delta,
    get_table_history,
    is_delta_table,
    read_delta_table,
    restore_delta_version,
    upsert_reviews_delta,
    write_delta_table,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_migrated_gold_and_silver_delta_tables_exist() -> None:
    gold_delta = PROJECT_ROOT / "data" / "gold" / "gold_reviews_delta"
    silver_delta = PROJECT_ROOT / "data" / "silver" / "reviews_delta"
    if not gold_delta.exists() or not silver_delta.exists():
        pytest.skip("Migrated Delta tables not present in environment")

    assert is_delta_table(silver_delta)
    assert is_delta_table(gold_delta)
    df_sample = read_delta_table(gold_delta, columns=["review_id", "source"])
    assert len(df_sample) == 225659


def test_delta_merge_time_travel_schema_evolution_and_compaction(tmp_path: Path) -> None:
    delta_path = tmp_path / "reviews_delta"

    # Version 0: Initial load (3 rows)
    df_v0 = pd.DataFrame(
        [
            {"source": "tiki", "review_id": "1", "product_id": "p1", "created_at": "2026-01-01", "label_final": "positive"},
            {"source": "tiki", "review_id": "2", "product_id": "p1", "created_at": "2026-01-02", "label_final": "positive"},
            {"source": "lazada", "review_id": "3", "product_id": "p2", "created_at": "2026-01-03", "label_final": "neutral"},
        ]
    )
    info_v0 = write_delta_table(df_v0, delta_path, mode="overwrite", partition_by=["source"])
    assert info_v0["version"] == 0
    assert is_delta_table(delta_path)

    # Version 1: ACID MERGE (update review_id='2' to 'negative' + insert review_id='4')
    df_merge = pd.DataFrame(
        [
            {"source": "tiki", "review_id": "2", "product_id": "p1", "created_at": "2026-01-02", "label_final": "negative"},
            {"source": "tiki", "review_id": "4", "product_id": "p3", "created_at": "2026-01-04", "label_final": "negative"},
        ]
    )
    res_merge = upsert_reviews_delta(delta_path, df_merge, key_columns=("source", "review_id"), merge_schema=False)
    assert res_merge["version"] == 1

    df_after_merge = read_delta_table(delta_path)
    assert len(df_after_merge) == 4
    updated_label = df_after_merge.loc[df_after_merge["review_id"] == "2", "label_final"].iloc[0]
    assert updated_label == "negative"

    # Version 2: Schema Evolution (add new column `verified_by`)
    df_evolved = pd.DataFrame(
        [
            {
                "source": "tiki",
                "review_id": "5",
                "product_id": "p3",
                "created_at": "2026-01-05",
                "label_final": "positive",
                "verified_by": "gemini",
            }
        ]
    )
    res_evo = upsert_reviews_delta(delta_path, df_evolved, key_columns=("source", "review_id"), merge_schema=True)
    assert res_evo["version"] == 2
    df_v2 = read_delta_table(delta_path, version=2)
    assert "verified_by" in df_v2.columns
    assert len(df_v2) == 5

    # Append extra small files then run Compaction + Z-ORDER
    for idx in range(6, 9):
        small_df = pd.DataFrame(
            [
                {
                    "source": "tiki",
                    "review_id": str(idx),
                    "product_id": "p1",
                    "created_at": f"2026-01-0{idx}",
                    "label_final": "positive",
                    "verified_by": "student",
                }
            ]
        )
        write_delta_table(small_df, delta_path, mode="append", partition_by=["source"])

    opt_res = compact_and_optimize_delta(delta_path, zorder_columns=["product_id", "created_at"])
    assert opt_res["files_after"] <= opt_res["files_before"]

    # Time Travel: verify v0 still has original 3 rows and original label
    df_travel_v0 = read_delta_table(delta_path, version=0)
    assert len(df_travel_v0) == 3
    assert df_travel_v0.loc[df_travel_v0["review_id"] == "2", "label_final"].iloc[0] == "positive"

    # RESTORE rollback to v0
    restore_res = restore_delta_version(delta_path, version=0)
    assert restore_res["restored_to_version"] == 0
    assert len(read_delta_table(delta_path)) == 3
    assert len(get_table_history(delta_path)) >= 5


def test_lakehouse_benchmark_report_integrity() -> None:
    bench_path = PROJECT_ROOT / "data" / "gold" / "lakehouse_benchmark.json"
    if not bench_path.exists():
        pytest.skip("Benchmark report not present in environment")

    report = json.loads(bench_path.read_text(encoding="utf-8"))
    assert report["dataset_rows"] == 225659
    assert report["storage_and_compression"]["size_reduction_pct_vs_parquet"] > 0
    assert report["compaction_and_query_benchmark"]["small_files_reduction_pct"] > 50
    assert report["lakehouse_capabilities_verified"]["schema_evolution"]["columns_after_merge_schema"] == 33
