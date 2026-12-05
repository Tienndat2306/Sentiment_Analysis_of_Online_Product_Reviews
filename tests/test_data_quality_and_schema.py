"""
Unit & Data Quality Tests for Data Engineering Layer (Bronze -> Silver -> Gold).
Covers:
- Configuration & seed loading
- Data Quality Gate validation (pass & failure scenarios)
- Gold Parquet schema contract verification
- Model Registry & evaluation artifact integrity
"""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from src.run_pipeline import verify_silver_dq_gate
from src.spark_jobs.etl_silver import load_seed_product_ids, load_settings
from src.spark_jobs.inference import GOLD_COLUMNS

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_load_settings_contains_core_sections() -> None:
    settings = load_settings(str(PROJECT_ROOT / "configs" / "settings.yaml"))
    assert "project" in settings
    assert "storage" in settings
    assert "spark" in settings
    assert "model" in settings
    assert settings["model"]["classes"] == ["negative", "neutral", "positive"]


def test_load_seed_product_ids_clean_format() -> None:
    seeds_path = PROJECT_ROOT / "data" / "seeds" / "products.jsonl"
    if not seeds_path.exists():
        pytest.skip("Seed file not present in environment")

    seed_ids = load_seed_product_ids(str(seeds_path))
    assert len(seed_ids) >= 100
    assert all(pid and not pid.endswith(".0") for pid in seed_ids)


def test_silver_dq_gate_passes_on_valid_report() -> None:
    dq_path = PROJECT_ROOT / "data" / "silver" / "dq_report.json"
    if not dq_path.exists():
        pytest.skip("Silver DQ report not present in environment")

    result = verify_silver_dq_gate()
    assert result["status"] == "SUCCESS"
    assert result["task_id"] == "verify_silver_dq_gate"


def test_silver_dq_gate_rejects_orphan_records(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fake_silver = tmp_path / "data" / "silver"
    fake_silver.mkdir(parents=True)
    bad_report = {
        "summary": {
            "total_silver_records": 5000,
            "text_usable_for_nlp": 2000,
            "not_in_seed_records": 12,
        }
    }
    (fake_silver / "dq_report.json").write_text(json.dumps(bad_report), encoding="utf-8")

    import src.run_pipeline as rp

    monkeypatch.setattr(rp, "ROOT_DIR", tmp_path)
    with pytest.raises(ValueError, match="Data Quality Gate FAILED"):
        verify_silver_dq_gate()


def test_gold_reviews_parquet_matches_schema_contract() -> None:
    gold_path = PROJECT_ROOT / "data" / "gold" / "gold_reviews.parquet"
    if not gold_path.exists():
        pytest.skip("Gold parquet not present in environment")

    schema = pq.read_schema(gold_path)
    actual_columns = set(schema.names)
    expected_columns = set(GOLD_COLUMNS)
    missing = expected_columns - actual_columns
    assert not missing, f"Gold parquet missing contract columns: {missing}"


def test_evaluation_reports_meet_quality_thresholds() -> None:
    eval_path = PROJECT_ROOT / "models" / "evaluation_report.json"
    spark_eval_path = PROJECT_ROOT / "models" / "spark_mllib_evaluation.json"
    if not eval_path.exists() or not spark_eval_path.exists():
        pytest.skip("Evaluation reports not present in environment")

    eval_data = json.loads(eval_path.read_text(encoding="utf-8"))
    spark_data = json.loads(spark_eval_path.read_text(encoding="utf-8"))

    assert eval_data["total_evaluated"] == 12618
    assert eval_data["macro_f1"] >= 0.75
    assert eval_data["accuracy"] >= 0.90
    assert spark_data["best_f1_macro"] >= 0.60
