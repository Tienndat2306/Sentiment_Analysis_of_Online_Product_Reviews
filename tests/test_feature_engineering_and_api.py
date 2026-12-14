"""
Unit & Integration Tests for NLP Feature Engineering and FastAPI BI Serving Layer.
Covers:
- TF-IDF vectorizer configuration and Vietnamese tokenization
- FastAPI dashboard endpoints (/, /api/models, /api/dashboard-data)
- Live AI Sentiment Sandbox (/api/predict) including Text-First conflict detection
"""

from __future__ import annotations

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from src.dashboard.app import STORE, app
from src.spark_jobs.feature_engineering import create_tfidf_vectorizer

PROJECT_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="module")
def api_client() -> TestClient:
    model_path = PROJECT_ROOT / "models" / "best_sentiment_model.joblib"
    gold_path = PROJECT_ROOT / "data" / "gold" / "gold_reviews.parquet"
    if not model_path.exists() or not gold_path.exists():
        pytest.skip("Model or Gold data artifacts not present in environment")

    if STORE.pipeline is None or STORE.df_reviews.empty:
        STORE.load_all()
    return TestClient(app)


def test_tfidf_vectorizer_vietnamese_ngrams() -> None:
    vec = create_tfidf_vectorizer(max_features=500, ngram_range=(1, 2), min_df=1)
    corpus = [
        "giao hàng nhanh đóng gói rất cẩn thận",
        "sản phẩm bị lỗi nguồn không khởi động được",
        "chất lượng tạm ổn so với giá tiền",
    ]
    matrix = vec.fit_transform(corpus)
    assert matrix.shape[0] == 3
    assert matrix.shape[1] > 0
    vocab = vec.get_feature_names_out()
    assert "giao hàng" in vocab


def test_dashboard_root_and_metadata_endpoints(api_client: TestClient) -> None:
    res_root = api_client.get("/")
    assert res_root.status_code == 200
    assert "text/html" in res_root.headers.get("content-type", "")

    res_models = api_client.get("/api/models")
    assert res_models.status_code == 200
    payload = res_models.json()
    assert "active_model" in payload
    assert "evaluation_report" in payload
    assert "spark_mllib_report" in payload


def test_dashboard_data_endpoint_returns_kpis(api_client: TestClient) -> None:
    res = api_client.get("/api/dashboard-data")
    assert res.status_code == 200
    data = res.json()
    assert "kpis" in data
    assert data["kpis"]["total_reviews"] > 0


def test_predict_detects_star_vs_text_conflict(api_client: TestClient) -> None:
    res = api_client.post(
        "/api/predict",
        json={
            "text": "Đóng gói xấu, hàng giao bị lỗi hư hỏng hoàn toàn, quá thất vọng không bao giờ mua lại",
            "rating": 5,
        },
    )
    assert res.status_code == 200
    body = res.json()
    assert body["label_weak"] == "positive"
    assert body["label_text"] == "negative"
    assert body["label_final"] == "negative"
    assert body["is_conflict"] is True
    assert 0.0 <= body["confidence_score"] <= 1.0


def test_predict_positive_agreement(api_client: TestClient) -> None:
    res = api_client.post(
        "/api/predict",
        json={
            "text": "Sản phẩm chính hãng, giao hàng siêu nhanh, dùng rất tốt và đáng tiền",
            "rating": 5,
        },
    )
    assert res.status_code == 200
    body = res.json()
    assert body["label_weak"] == "positive"
    assert body["label_final"] == "positive"
    assert body["is_conflict"] is False


def test_predict_short_text_uses_weak_label(api_client: TestClient) -> None:
    res = api_client.post(
        "/api/predict",
        json={"text": "ok", "rating": 5},
    )
    assert res.status_code == 200
    body = res.json()
    assert body["word_count"] == 1
    assert body["label_final"] == "positive"
    assert body["is_conflict"] is False


def test_predict_mixed_review_overrides_unlikely_star_label(api_client: TestClient) -> None:
    res = api_client.post(
        "/api/predict",
        json={
            "text": "Hàng nhận về trong 3 ngày đầu rất tốt nhưng lại bị hỏng sau 7 ngày",
            "rating": 5,
        },
    )
    assert res.status_code == 200
    body = res.json()
    assert body["label_weak"] == "positive"
    assert body["label_final"] != "positive"
    assert body["is_conflict"] is True
    assert "is_noisy" not in body["decision_rule"]
    assert "label_weak" not in body["decision_rule"]


def test_temporal_drift_and_product_timeline_endpoints(api_client: TestClient) -> None:
    res = api_client.get("/api/temporal-drift")
    assert res.status_code == 200
    data = res.json()
    assert "product_drift_summary" in data
    assert "journey_summary" in data
    assert "transition_matrix" in data
    assert len(data["transition_matrix"]) == 25

    if data["product_drift_summary"]["total_eligible"] > 0:
        assert len(data["top_improved_products"]) > 0
        sample_pid = data["top_improved_products"][0]["product_id"]
        res_tl = api_client.get(f"/api/product/{sample_pid}/drift-timeline")
        assert res_tl.status_code == 200
        tl = res_tl.json()
        assert tl["product_id"] == sample_pid
        assert len(tl["timeline"]) > 0

    res_lazada = api_client.get("/api/temporal-drift", params={"source": "lazada"})
    assert res_lazada.status_code == 200
    assert res_lazada.json()["journey_summary"]["lazada_notice"] is True


def test_verify_gemini_endpoint_and_isolated_save(
    api_client: TestClient, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    import pandas as pd
    from src.dashboard import app as dash_app

    sandbox_file = tmp_path / "sandbox_gemini_labels.parquet"
    monkeypatch.setattr(dash_app, "SANDBOX_GEMINI_LABELS_PATH", sandbox_file)
    monkeypatch.setenv("GEMINI_API_KEY", "test-key")
    monkeypatch.setattr(
        dash_app,
        "_call_gemini_single",
        lambda text, rating, api_key: {
            "sentiment": "negative",
            "reason": "Sản phẩm bị hỏng sau 7 ngày sử dụng nên trải nghiệm thực tế là tiêu cực.",
            "model_used": "gemini-2.5-flash-lite",
        },
    )

    res = api_client.post(
        "/api/verify-gemini",
        json={
            "text": "Hàng nhận về trong 3 ngày đầu rất tốt nhưng lại bị hỏng sau 7 ngày",
            "rating": 5,
            "save_to_dataset": True,
        },
    )
    assert res.status_code == 200
    body = res.json()
    assert body["label_gemini"] == "negative"
    assert body["is_conflict"] is True
    assert body["saved"] is True
    assert body["saved_path"] == "data/silver/sandbox_gemini_labels.parquet"
    assert body["total_saved_records"] == 1
    assert sandbox_file.exists()

    df_saved = pd.read_parquet(sandbox_file)
    assert len(df_saved) == 1
    assert df_saved.iloc[0]["source"] == "sandbox_gemini"
    assert df_saved.iloc[0]["label_gemini"] == "negative"
