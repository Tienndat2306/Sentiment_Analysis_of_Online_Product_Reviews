"""
Anfra-Style BI & AI Sentiment Analytics Server (FastAPI + Governed Semantic Layer)
==================================================================================
Ứng dụng Dashboard phân tích cảm xúc đa chiều cho Đề tài 4 (Tiki & Lazada):
- Kiến trúc Governed Semantic Layer (lấy cảm hứng từ Anfra BI-as-Code):
  + Tự động kết nối MongoDB (`ecommerce_sentiment`) nếu dịch vụ đang chạy,
    và fallback mượt mà sang động cơ OLAP In-Memory đọc trực tiếp các bảng Parquet tầng Gold (`data/gold/`).
  + Cung cấp các endpoint ngữ nghĩa chuẩn hóa (Cross-filtering toàn cục theo Sàn, Ngành hàng,
    Phân khúc giá, Thời gian mà không cần tải lại trang).
  + Tích hợp cổng Live AI Sentiment Sandbox gọi trực tiếp `models/best_sentiment_model.joblib`
    kèm Ma trận quyết định Text-First để kiểm thử trực tiếp khi bảo vệ đồ án.

Cách khởi chạy:
    python src/dashboard/app.py
Hoặc:
    uvicorn src.dashboard.app:app --host 127.0.0.1 --port 8501 --reload
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import webbrowser
from datetime import datetime, timezone
from pathlib import Path
from threading import Timer
from typing import Any, Dict, List, Optional

if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except Exception:
        pass

ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import joblib
import numpy as np
import pandas as pd
import requests
import uvicorn
import yaml
try:
    from dotenv import load_dotenv
    load_dotenv(ROOT_DIR / ".env")
except Exception:
    pass
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("SentimentDashboard")

app = FastAPI(
    title="Tiki & Lazada Sentiment Analytics BI (Anfra-Style Semantic Engine)",
    version="1.0.0",
)

DASHBOARD_DIR = Path(__file__).resolve().parent
TEMPLATES_DIR = DASHBOARD_DIR / "templates"
TEMPLATE_PATH = TEMPLATES_DIR / "index.html"
templates = Jinja2Templates(directory=str(TEMPLATES_DIR))
STATIC_DIR = DASHBOARD_DIR / "static"
if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


class PredictRequest(BaseModel):
    text: str
    rating: int = 5


class SemanticDataStore:
    """Kho dữ liệu ngữ nghĩa (Governed Semantic Store) nạp sẵn các bảng Gold & Model vào RAM."""

    def __init__(self) -> None:
        self.gold_dir = ROOT_DIR / "data" / "gold"
        self.seeds_path = ROOT_DIR / "data" / "seeds" / "products.jsonl"
        self.models_dir = ROOT_DIR / "models"
        self.config_path = ROOT_DIR / "configs" / "settings.yaml"

        self.storage_mode = "Delta Lakehouse OLAP (data/gold/*_delta)"
        self.mongo_connected = False
        self.delta_enabled = False

        self.df_reviews: pd.DataFrame = pd.DataFrame()
        self.df_product: pd.DataFrame = pd.DataFrame()
        self.df_time: pd.DataFrame = pd.DataFrame()
        self.df_customer: pd.DataFrame = pd.DataFrame()
        self.df_price_tier: pd.DataFrame = pd.DataFrame()
        self.df_category: pd.DataFrame = pd.DataFrame()
        self.df_journey: pd.DataFrame = pd.DataFrame()
        self.df_drift: pd.DataFrame = pd.DataFrame()

        self.summary_report: Dict[str, Any] = {}
        self.model_metadata: Dict[str, Any] = {}
        self.eval_report: Dict[str, Any] = {}
        self.spark_eval_report: Dict[str, Any] = {}
        self.dq_report: Dict[str, Any] = {}
        self.pipeline: Any = None

    def load_all(self) -> None:
        logger.info("Đang khởi tạo Governed Semantic Store cho Dashboard...")

        # 1. Kiểm tra kết nối MongoDB nếu có
        settings = {}
        if self.config_path.exists():
            with open(self.config_path, "r", encoding="utf-8") as f:
                settings = yaml.safe_load(f) or {}

        try:
            from pymongo import MongoClient

            uri = settings.get("mongodb", {}).get("uri", "mongodb://localhost:27017")
            db_name = settings.get("mongodb", {}).get("database", "ecommerce_sentiment")
            client = MongoClient(uri, serverSelectionTimeoutMS=1200)
            client.server_info()
            db = client[db_name]
            if db["trends_by_product"].count_documents({}, limit=1) > 0:
                self.mongo_connected = True
                self.storage_mode = f"MongoDB ({db_name}) + Parquet OLAP"
                logger.info("Đã kết nối thành công với MongoDB [%s]", db_name)
            client.close()
        except Exception:
            self.mongo_connected = False
            self.storage_mode = "Parquet OLAP Engine (data/gold/)"

        # 2. Nạp các bảng Marts từ data/gold/ (ưu tiên Delta Lake, fallback mượt sang Parquet)
        self.df_product = self._read_gold_table("trends_by_product")
        self.df_time = self._read_gold_table("trends_by_time")
        self.df_customer = self._read_gold_table("trends_by_customer")
        self.df_price_tier = self._read_gold_table("trends_by_price_tier")
        self.df_category = self._read_gold_table("trends_by_category")
        self.df_journey = self._read_gold_table_optional("trends_customer_journey")
        self.df_drift = self._read_gold_table_optional("trends_product_drift")
        if not self.df_journey.empty:
            self.df_journey["product_id"] = self.df_journey["product_id"].astype(str)
            self.df_journey["first_date"] = pd.to_datetime(self.df_journey["first_date"], errors="coerce")
            self.df_journey["last_date"] = pd.to_datetime(self.df_journey["last_date"], errors="coerce")
        if not self.df_drift.empty:
            self.df_drift["product_id"] = self.df_drift["product_id"].astype(str)
            self.df_drift["first_date"] = pd.to_datetime(self.df_drift["first_date"], errors="coerce")
            self.df_drift["last_date"] = pd.to_datetime(self.df_drift["last_date"], errors="coerce")

        # 3. Nạp bảng Fact gold_reviews (Delta Lake hoặc Parquet) và enrich với price_tier & category_group
        cols_to_load = [
            "review_id",
            "product_id",
            "product_name",
            "rating",
            "content_clean",
            "is_text_usable",
            "label_weak",
            "label_text",
            "confidence_score",
            "label_final",
            "is_conflict",
            "is_noisy",
            "is_photo",
            "created_at",
            "seller_name",
            "category_name",
            "source",
            "prediction_source",
        ]
        self.df_reviews = self._read_gold_table("gold_reviews", columns=cols_to_load)
        if self.delta_enabled and not self.mongo_connected:
            self.storage_mode = "Delta Lakehouse OLAP (data/gold/*_delta)"
        elif self.delta_enabled and self.mongo_connected:
            self.storage_mode = self.storage_mode.replace("Parquet OLAP", "Delta Lakehouse OLAP")

        # Map price & price_tier từ df_product sang df_reviews để hỗ trợ lọc chéo (Cross-filter) tức thì
        self.df_product["product_id"] = self.df_product["product_id"].astype(str)
        prod_meta = self.df_product[
            ["source", "product_id", "price", "price_tier", "category_group"]
        ].drop_duplicates(subset=["source", "product_id"])
        self.df_reviews["product_id"] = self.df_reviews["product_id"].astype(str)
        self.df_reviews = self.df_reviews.merge(prod_meta, on=["source", "product_id"], how="left")
        self.df_reviews["created_at"] = pd.to_datetime(self.df_reviews["created_at"], errors="coerce")
        self.df_reviews["year_month"] = self.df_reviews["created_at"].dt.strftime("%Y-%m")
        self.df_reviews["year"] = self.df_reviews["created_at"].dt.year.fillna(2026).astype(int)

        # 4. Nạp các file JSON Metadata & Evaluation
        self._load_json_into("trends_summary_report.json", self.gold_dir, "summary_report")
        self._load_json_into("metadata.json", self.models_dir, "model_metadata")
        self._load_json_into("evaluation_report.json", self.models_dir, "eval_report")
        self._load_json_into("spark_mllib_evaluation.json", self.models_dir, "spark_eval_report")
        self._load_json_into("dq_report.json", ROOT_DIR / "data" / "silver", "dq_report")

        # 5. Nạp model phục vụ Live AI Sentiment Sandbox
        model_file = self.models_dir / "best_sentiment_model.joblib"
        if model_file.exists():
            self.pipeline = joblib.load(model_file)
            logger.info("Đã nạp thành công mô hình AI: %s", model_file.name)

        logger.info(
            "✅ Semantic Store sẵn sàng: %d đánh giá, %d sản phẩm.",
            len(self.df_reviews),
            len(self.df_product),
        )

    def _read_gold_table(
        self, table_stem: str, columns: Optional[List[str]] = None
    ) -> pd.DataFrame:
        """Ưu tiên đọc Delta Lake Table (`{table_stem}_delta`), tự động fallback về `.parquet` nếu chưa có."""
        delta_dir = self.gold_dir / f"{table_stem}_delta"
        if delta_dir.is_dir() and (delta_dir / "_delta_log").is_dir():
            try:
                from deltalake import DeltaTable

                self.delta_enabled = True
                return DeltaTable(str(delta_dir)).to_pandas(columns=columns)
            except Exception as exc:
                logger.warning("Không đọc được Delta Table %s (%s), fallback về Parquet.", delta_dir, exc)
        return pd.read_parquet(self.gold_dir / f"{table_stem}.parquet", columns=columns)

    def _read_gold_table_optional(self, table_stem: str) -> pd.DataFrame:
        """Đọc bảng Gold Mart tùy chọn; trả về DataFrame rỗng nếu chưa được sinh."""
        delta_dir = self.gold_dir / f"{table_stem}_delta"
        parquet_file = self.gold_dir / f"{table_stem}.parquet"
        if (delta_dir.is_dir() and (delta_dir / "_delta_log").is_dir()) or parquet_file.exists():
            return self._read_gold_table(table_stem)
        return pd.DataFrame()

    def _load_json_into(self, filename: str, folder: Path, attr: str) -> None:
        p = folder / filename
        if p.exists():
            with open(p, "r", encoding="utf-8") as f:
                setattr(self, attr, json.load(f))

    def filter_reviews(
        self,
        source: str = "all",
        category_group: str = "ALL",
        price_tier: str = "ALL",
        start_year: int = 2020,
    ) -> pd.DataFrame:
        df = self.df_reviews
        mask = pd.Series(True, index=df.index)
        if source and source.lower() != "all":
            mask &= df["source"] == source.lower()
        if category_group and category_group != "ALL":
            mask &= df["category_group"] == category_group
        if price_tier and price_tier != "ALL":
            mask &= df["price_tier"] == price_tier
        if start_year and start_year > 2014:
            mask &= df["year"] >= int(start_year)
        return df.loc[mask]

    def filter_products(
        self,
        source: str = "all",
        category_group: str = "ALL",
        price_tier: str = "ALL",
    ) -> pd.DataFrame:
        df = self.df_product
        mask = pd.Series(True, index=df.index)
        if source and source.lower() != "all":
            mask &= df["source"] == source.lower()
        if category_group and category_group != "ALL":
            mask &= df["category_group"] == category_group
        if price_tier and price_tier != "ALL":
            mask &= df["price_tier"] == price_tier
        return df.loc[mask]


STORE = SemanticDataStore()


@app.on_event("startup")
def on_startup() -> None:
    if STORE.df_reviews.empty:
        STORE.load_all()


@app.get("/", response_class=HTMLResponse)
def serve_dashboard(request: Request) -> HTMLResponse:
    if not TEMPLATE_PATH.exists():
        raise HTTPException(status_code=500, detail=f"Không tìm thấy giao diện tại {TEMPLATE_PATH}")
    return templates.TemplateResponse(request=request, name="index.html")


@app.get("/api/dashboard-data")
def get_dashboard_data(
    source: str = Query("all", description="tiki | lazada | all"),
    category_group: str = Query("ALL", description="Nhóm ngành hàng liên sàn"),
    price_tier: str = Query("ALL", description="Phân khúc giá"),
    start_year: int = Query(2021, description="Năm bắt đầu trên biểu đồ thời gian"),
) -> Dict[str, Any]:
    """Endpoint ngữ nghĩa trung tâm: Trả về toàn bộ số liệu KPI và các chiều phân tích đã lọc chéo (Cross-filtered)."""
    df_rev = STORE.filter_reviews(
        source=source,
        category_group=category_group,
        price_tier=price_tier,
        start_year=2014,  # KPI tổng tính trên toàn bộ lịch sử của bộ lọc
    )
    df_prod = STORE.filter_products(
        source=source,
        category_group=category_group,
        price_tier=price_tier,
    )

    total_reviews = len(df_rev)
    usable_df = df_rev[df_rev["is_text_usable"] == True]
    usable_count = len(usable_df)

    avg_rating = round(float(df_rev["rating"].mean()), 2) if total_reviews > 0 else 0.0

    # Phân bố 3 lớp cảm xúc (Toàn bộ & Chỉ tính review có văn bản)
    all_counts = df_rev["label_final"].value_counts().to_dict()
    pos_all = int(all_counts.get("positive", 0))
    neu_all = int(all_counts.get("neutral", 0))
    neg_all = int(all_counts.get("negative", 0))

    txt_counts = usable_df["label_final"].value_counts().to_dict()
    pos_txt = int(txt_counts.get("positive", 0))
    neu_txt = int(txt_counts.get("neutral", 0))
    neg_txt = int(txt_counts.get("negative", 0))

    conflict_count = int(usable_df["is_conflict"].sum()) if usable_count > 0 else 0
    conflict_pct = round(conflict_count * 100.0 / max(usable_count, 1), 2)
    high_star_neg = int(((usable_df["rating"] >= 4) & (usable_df["label_final"] == "negative")).sum())
    anomaly_prod_count = int(df_prod["is_anomaly_negative"].sum()) if not df_prod.empty else 0

    # Phân bố nguồn nhãn (Data Lineage)
    src_counts = df_rev["prediction_source"].value_counts().to_dict()

    # 1. Chuỗi thời gian theo tháng (lọc theo start_year)
    df_time_filtered = df_rev[df_rev["year"] >= int(start_year)]
    if not df_time_filtered.empty:
        ts_grp = (
            df_time_filtered.groupby("year_month", as_index=False)
            .agg(
                total_reviews=("review_id", "count"),
                avg_rating=("rating", "mean"),
                positive_count=("label_final", lambda s: int((s == "positive").sum())),
                neutral_count=("label_final", lambda s: int((s == "neutral").sum())),
                negative_count=("label_final", lambda s: int((s == "negative").sum())),
                conflict_count=("is_conflict", lambda s: int(s.sum())),
            )
            .sort_values("year_month")
        )
        ts_grp["positive_pct"] = (ts_grp["positive_count"] * 100.0 / ts_grp["total_reviews"]).round(2)
        ts_grp["neutral_pct"] = (ts_grp["neutral_count"] * 100.0 / ts_grp["total_reviews"]).round(2)
        ts_grp["negative_pct"] = (ts_grp["negative_count"] * 100.0 / ts_grp["total_reviews"]).round(2)
        ts_grp["avg_rating"] = ts_grp["avg_rating"].round(2)
        time_series = ts_grp.to_dict(orient="records")
    else:
        time_series = []

    # 2. Xu hướng theo Phân khúc giá (Price Tier)
    tier_order = {"Bình dân (< 200k)": 1, "Tầm trung (200k - 1.5M)": 2, "Cao cấp (> 1.5M)": 3}
    df_for_tier = STORE.filter_reviews(source=source, category_group=category_group, price_tier="ALL", start_year=2014)
    price_tier_rows = []
    if not df_for_tier.empty:
        for tier_name, grp in df_for_tier.groupby("price_tier"):
            if tier_name == "Chưa xác định":
                continue
            u_grp = grp[grp["is_text_usable"] == True]
            n_tot = len(grp)
            n_u = len(u_grp)
            price_tier_rows.append(
                {
                    "price_tier": tier_name,
                    "order": tier_order.get(str(tier_name), 9),
                    "total_products": int(grp["product_id"].nunique()),
                    "total_reviews": n_tot,
                    "usable_text_reviews": n_u,
                    "avg_rating": round(float(grp["rating"].mean()), 2),
                    "negative_pct": round(float((grp["label_final"] == "negative").sum() * 100.0 / max(n_tot, 1)), 2),
                    "text_positive_pct": round(
                        float((u_grp["label_final"] == "positive").sum() * 100.0 / max(n_u, 1)), 2
                    ),
                    "text_neutral_pct": round(
                        float((u_grp["label_final"] == "neutral").sum() * 100.0 / max(n_u, 1)), 2
                    ),
                    "text_negative_pct": round(
                        float((u_grp["label_final"] == "negative").sum() * 100.0 / max(n_u, 1)), 2
                    ),
                    "conflict_pct": round(float(u_grp["is_conflict"].sum() * 100.0 / max(n_u, 1)), 2),
                }
            )
        price_tier_rows.sort(key=lambda x: x["order"])

    # 3. Xu hướng theo Ngành hàng (Category Group)
    df_for_cat = STORE.filter_reviews(source=source, category_group="ALL", price_tier=price_tier, start_year=2014)
    category_rows = []
    if not df_for_cat.empty:
        for cat_name, grp in df_for_cat.groupby("category_group"):
            u_grp = grp[grp["is_text_usable"] == True]
            n_tot = len(grp)
            n_u = len(u_grp)
            category_rows.append(
                {
                    "category_group": str(cat_name),
                    "total_products": int(grp["product_id"].nunique()),
                    "total_reviews": n_tot,
                    "usable_text_reviews": n_u,
                    "avg_rating": round(float(grp["rating"].mean()), 2),
                    "text_positive_pct": round(
                        float((u_grp["label_final"] == "positive").sum() * 100.0 / max(n_u, 1)), 2
                    ),
                    "text_neutral_pct": round(
                        float((u_grp["label_final"] == "neutral").sum() * 100.0 / max(n_u, 1)), 2
                    ),
                    "text_negative_pct": round(
                        float((u_grp["label_final"] == "negative").sum() * 100.0 / max(n_u, 1)), 2
                    ),
                    "conflict_pct": round(float(u_grp["is_conflict"].sum() * 100.0 / max(n_u, 1)), 2),
                    "high_star_negative_count": int(
                        ((u_grp["rating"] >= 4) & (u_grp["label_final"] == "negative")).sum()
                    ),
                }
            )
        category_rows.sort(key=lambda x: x["total_reviews"], reverse=True)

    # 4. Ma trận Heatmap Ngành hàng x Phân khúc giá (% Tiêu cực trên văn bản)
    heatmap_matrix = []
    tier_labels = ["Bình dân (< 200k)", "Tầm trung (200k - 1.5M)", "Cao cấp (> 1.5M)"]
    cat_labels = [c["category_group"] for c in category_rows]
    if not df_for_cat.empty:
        u_all = df_for_cat[df_for_cat["is_text_usable"] == True]
        for c_idx, c_name in enumerate(cat_labels):
            for t_idx, t_name in enumerate(tier_labels):
                cell = u_all[(u_all["category_group"] == c_name) & (u_all["price_tier"] == t_name)]
                if len(cell) >= 5:
                    neg_rate = round(float((cell["label_final"] == "negative").sum() * 100.0 / len(cell)), 1)
                else:
                    neg_rate = 0.0
                heatmap_matrix.append([t_idx, c_idx, neg_rate, int(len(cell))])

    # 5. Nhóm khách hàng (is_photo, purchase_frequency, top sellers)
    src_filter = source.lower() if source.lower() in ("tiki", "lazada") else "all"
    cust_df = STORE.df_customer[STORE.df_customer["source"] == src_filter]
    photo_segments = cust_df[cust_df["segment_type"] == "photo_behavior"].to_dict(orient="records")
    freq_segments = cust_df[cust_df["segment_type"] == "purchase_frequency"].to_dict(orient="records")
    seller_df = STORE.df_customer[STORE.df_customer["segment_type"] == "seller"]
    if src_filter != "all":
        seller_df = seller_df[seller_df["source"] == src_filter]
    top_sellers = seller_df.sort_values("total_reviews", ascending=False).head(12).to_dict(orient="records")

    # 6. Mẫu các đánh giá Mâu thuẫn điển hình (4-5 sao nhưng văn bản tiêu cực / trung lập)
    conflict_samples_df = usable_df[
        (usable_df["is_conflict"] == True) & (usable_df["rating"] >= 4) & (usable_df["label_final"] == "negative")
    ].sort_values("confidence_score", ascending=False)
    conflict_samples = []
    for _, r in conflict_samples_df.head(20).iterrows():
        conflict_samples.append(
            {
                "review_id": str(r["review_id"]),
                "source": str(r["source"]),
                "product_name": str(r["product_name"]),
                "category_group": str(r["category_group"]),
                "price_tier": str(r["price_tier"]),
                "rating": int(r["rating"]),
                "label_weak": str(r["label_weak"]),
                "label_final": str(r["label_final"]),
                "confidence_score": 0.0 if pd.isna(r["confidence_score"]) else round(float(r["confidence_score"]), 3),
                "prediction_source": str(r["prediction_source"]),
                "content_clean": str(r["content_clean"]),
            }
        )

    return {
        "storage_mode": STORE.storage_mode,
        "kpis": {
            "total_reviews": total_reviews,
            "total_products": int(len(df_prod)),
            "usable_text_reviews": usable_count,
            "usable_text_pct": round(usable_count * 100.0 / max(total_reviews, 1), 1),
            "avg_rating": avg_rating,
            "positive_all": pos_all,
            "neutral_all": neu_all,
            "negative_all": neg_all,
            "positive_all_pct": round(pos_all * 100.0 / max(total_reviews, 1), 2),
            "neutral_all_pct": round(neu_all * 100.0 / max(total_reviews, 1), 2),
            "negative_all_pct": round(neg_all * 100.0 / max(total_reviews, 1), 2),
            "positive_text": pos_txt,
            "neutral_text": neu_txt,
            "negative_text": neg_txt,
            "positive_text_pct": round(pos_txt * 100.0 / max(usable_count, 1), 2),
            "neutral_text_pct": round(neu_txt * 100.0 / max(usable_count, 1), 2),
            "negative_text_pct": round(neg_txt * 100.0 / max(usable_count, 1), 2),
            "conflict_count": conflict_count,
            "conflict_pct": conflict_pct,
            "high_star_neg_count": high_star_neg,
            "anomaly_product_count": anomaly_prod_count,
            "prediction_sources": {
                "phobert_teacher": int(src_counts.get("phobert_teacher", 0)),
                "gemini_verified": int(src_counts.get("gemini_verified", 0)),
                "phobert_weak_agree": int(src_counts.get("phobert_weak_agree", 0)),
                "rule_weak_label": int(src_counts.get("rule_weak_label", 0)),
            },
        },
        "time_series": time_series,
        "price_tiers": price_tier_rows,
        "categories": category_rows,
        "heatmap": {
            "tiers": tier_labels,
            "categories": cat_labels,
            "data": heatmap_matrix,
        },
        "customer_segments": {
            "photo": photo_segments,
            "frequency": freq_segments,
            "sellers": top_sellers,
        },
        "conflict_samples": conflict_samples,
    }


@app.get("/api/products")
def get_products_table(
    source: str = Query("all"),
    category_group: str = Query("ALL"),
    price_tier: str = Query("ALL"),
    search: str = Query(""),
    anomaly_only: bool = Query(False),
    sort_by: str = Query("total_reviews"),
    limit: int = Query(100, ge=10, le=700),
) -> Dict[str, Any]:
    """Danh sách sản phẩm tương tác kèm bộ lọc tìm kiếm và cảnh báo bất thường."""
    df = STORE.filter_products(source=source, category_group=category_group, price_tier=price_tier).copy()
    if anomaly_only:
        df = df[df["is_anomaly_negative"] == True]
    if search.strip():
        q = search.strip().lower()
        df = df[
            df["product_name"].fillna("").str.lower().str.contains(q, regex=False)
            | df["product_id"].astype(str).str.contains(q, regex=False)
        ]

    valid_sort_cols = {
        "total_reviews": False,
        "text_negative_pct": False,
        "negative_pct": False,
        "conflict_pct": False,
        "avg_rating": True,
        "price": False,
    }
    asc = valid_sort_cols.get(sort_by, False)
    if sort_by in df.columns:
        df = df.sort_values(by=[sort_by, "total_reviews"], ascending=[asc, False])

    total_matched = len(df)
    records = df.head(limit).replace({np.nan: None}).to_dict(orient="records")
    return {
        "total_matched": total_matched,
        "products": records,
    }


@app.get("/api/product/{product_id}/reviews")
def get_product_reviews_drilldown(
    product_id: str,
    sentiment: str = Query("all"),
    conflict_only: bool = Query(False),
    limit: int = Query(40, ge=5, le=200),
) -> Dict[str, Any]:
    """Drill-down: Xem chi tiết các bình luận thực tế của 1 sản phẩm cụ thể."""
    df = STORE.df_reviews[
        (STORE.df_reviews["product_id"] == str(product_id)) & (STORE.df_reviews["is_text_usable"] == True)
    ].copy()
    if sentiment in ("positive", "neutral", "negative"):
        df = df[df["label_final"] == sentiment]
    if conflict_only:
        df = df[df["is_conflict"] == True]

    df = df.sort_values(by=["is_conflict", "created_at"], ascending=[False, False])
    items = []
    for _, r in df.head(limit).iterrows():
        items.append(
            {
                "review_id": str(r["review_id"]),
                "rating": int(r["rating"]),
                "content_clean": str(r["content_clean"]),
                "label_weak": str(r["label_weak"]),
                "label_final": str(r["label_final"]),
                "confidence_score": 0.0 if pd.isna(r["confidence_score"]) else round(float(r["confidence_score"]), 3),
                "is_conflict": bool(r["is_conflict"]),
                "prediction_source": str(r["prediction_source"]),
                "created_at": r["created_at"].strftime("%Y-%m-%d") if pd.notna(r["created_at"]) else "",
            }
        )
    return {
        "product_id": product_id,
        "total_usable_reviews": len(df),
        "reviews": items,
    }


@app.get("/api/temporal-drift")
def get_temporal_drift(
    source: str = Query("all", description="tiki | lazada | all"),
    category_group: str = Query("ALL", description="Nhóm ngành hàng liên sàn"),
    price_tier: str = Query("ALL", description="Phân khúc giá"),
    direction: str = Query("changed", description="changed | improved | declined | unchanged | all"),
    text_only: bool = Query(True, description="Chỉ hiện cặp mua lại có đủ văn bản cả 2 lần"),
    limit: int = Query(40, ge=5, le=200),
) -> Dict[str, Any]:
    """Endpoint cho Tab Biến động theo thời gian:
    1) Biến động chất lượng sản phẩm (Giai đoạn đầu vs. Giai đoạn sau)
    2) Hành trình khách mua lặp lại cùng sản phẩm (Ma trận chuyển đổi sao & Đối chiếu Trước/Sau)
    """
    src_norm = (source or "all").lower()

    def _apply_common_filters(df: pd.DataFrame) -> pd.DataFrame:
        if df.empty:
            return df
        mask = pd.Series(True, index=df.index)
        if src_norm != "all":
            mask &= df["source"] == src_norm
        if category_group and category_group != "ALL":
            mask &= df["category_group"] == category_group
        if price_tier and price_tier != "ALL":
            mask &= df["price_tier"] == price_tier
        return df.loc[mask]

    # --- PHẦN 1: BIẾN ĐỘNG CHẤT LƯỢNG SẢN PHẨM ---
    df_d = _apply_common_filters(STORE.df_drift)
    if not df_d.empty:
        n_total_drift = int(len(df_d))
        n_imp_prod = int((df_d["drift_status"] == "improved").sum())
        n_dec_prod = int((df_d["drift_status"] == "declined").sum())
        n_stb_prod = int((df_d["drift_status"] == "stable").sum())
        avg_rating_delta = round(float(df_d["rating_delta"].mean()), 3)

        def _serialize_drift_rows(sub_df: pd.DataFrame) -> List[Dict[str, Any]]:
            rows = []
            for _, r in sub_df.iterrows():
                rows.append(
                    {
                        "source": str(r["source"]),
                        "product_id": str(r["product_id"]),
                        "product_name": str(r["product_name"]),
                        "category_group": str(r["category_group"]),
                        "price_tier": str(r["price_tier"]),
                        "total_reviews": int(r["total_reviews"]),
                        "span_days": int(r["span_days"]),
                        "first_date": r["first_date"].strftime("%Y-%m-%d") if pd.notna(r["first_date"]) else "",
                        "last_date": r["last_date"].strftime("%Y-%m-%d") if pd.notna(r["last_date"]) else "",
                        "early_avg_rating": round(float(r["early_avg_rating"]), 2),
                        "late_avg_rating": round(float(r["late_avg_rating"]), 2),
                        "rating_delta": round(float(r["rating_delta"]), 2),
                        "early_neg_pct": round(float(r["early_neg_pct"]), 1),
                        "late_neg_pct": round(float(r["late_neg_pct"]), 1),
                        "neg_pct_delta": round(float(r["neg_pct_delta"]), 1),
                        "drift_status": str(r["drift_status"]),
                    }
                )
            return rows

        top_improved = _serialize_drift_rows(
            df_d.sort_values(by=["rating_delta", "neg_pct_delta", "total_reviews"], ascending=[False, True, False]).head(12)
        )
        top_declined = _serialize_drift_rows(
            df_d.sort_values(by=["rating_delta", "neg_pct_delta", "total_reviews"], ascending=[True, False, False]).head(12)
        )
        selector_products = _serialize_drift_rows(
            df_d.sort_values(by=["total_reviews"], ascending=[False]).head(80)
        )
    else:
        n_total_drift = n_imp_prod = n_dec_prod = n_stb_prod = 0
        avg_rating_delta = 0.0
        top_improved = []
        top_declined = []
        selector_products = []

    # --- PHẦN 2: HÀNH TRÌNH KHÁCH MUA LẶP LẠI CÙNG SẢN PHẨM (TIKI) ---
    df_j = _apply_common_filters(STORE.df_journey)
    if not df_j.empty:
        total_pairs = int(len(df_j))
        j_imp = int((df_j["journey_status"] == "improved").sum())
        j_dec = int((df_j["journey_status"] == "declined").sum())
        j_unc = int((df_j["journey_status"] == "unchanged").sum())
        j_changed = j_imp + j_dec
        j_both_text = int(df_j["both_usable_text"].sum())
        j_changed_text = int(((df_j["rating_delta"] != 0) & (df_j["both_usable_text"] == True)).sum())
        avg_days_gap = round(float(df_j["days_gap"].mean()), 1)

        # Ma trận chuyển đổi 5x5: [last_idx (0..4), first_idx (0..4), count]
        ct = pd.crosstab(df_j["first_rating"], df_j["last_rating"])
        transition_matrix = []
        for f_star in range(1, 6):
            for l_star in range(1, 6):
                cnt = int(ct.loc[f_star, l_star]) if (f_star in ct.index and l_star in ct.columns) else 0
                transition_matrix.append([l_star - 1, f_star - 1, cnt])

        # Lọc danh sách cặp Trước vs. Sau
        j_filtered = df_j.copy()
        if direction == "changed":
            j_filtered = j_filtered[j_filtered["rating_delta"] != 0]
        elif direction in ("improved", "declined", "unchanged"):
            j_filtered = j_filtered[j_filtered["journey_status"] == direction]
        if text_only:
            j_filtered = j_filtered[j_filtered["both_usable_text"] == True]

        j_filtered = j_filtered.assign(_abs_delta=j_filtered["rating_delta"].abs()).sort_values(
            by=["both_usable_text", "_abs_delta", "days_gap"], ascending=[False, False, False]
        )

        journey_pairs = []
        for _, r in j_filtered.head(limit).iterrows():
            journey_pairs.append(
                {
                    "source": str(r["source"]),
                    "customer_id": str(r["customer_id"]),
                    "customer_name": str(r["customer_name"]) if pd.notna(r["customer_name"]) else "Khách hàng",
                    "product_id": str(r["product_id"]),
                    "product_name": str(r["product_name"]),
                    "category_group": str(r["category_group"]),
                    "price_tier": str(r["price_tier"]),
                    "n_reviews": int(r["n_reviews"]),
                    "days_gap": int(r["days_gap"]),
                    "first_date": r["first_date"].strftime("%Y-%m-%d") if pd.notna(r["first_date"]) else "",
                    "last_date": r["last_date"].strftime("%Y-%m-%d") if pd.notna(r["last_date"]) else "",
                    "first_rating": int(r["first_rating"]),
                    "last_rating": int(r["last_rating"]),
                    "rating_delta": int(r["rating_delta"]),
                    "first_label": str(r["first_label"]),
                    "last_label": str(r["last_label"]),
                    "first_text": str(r["first_text"]) if pd.notna(r["first_text"]) else "",
                    "last_text": str(r["last_text"]) if pd.notna(r["last_text"]) else "",
                    "both_usable_text": bool(r["both_usable_text"]),
                    "journey_status": str(r["journey_status"]),
                }
            )
    else:
        total_pairs = j_imp = j_dec = j_unc = j_changed = j_both_text = j_changed_text = 0
        avg_days_gap = 0.0
        transition_matrix = [[l_i, f_i, 0] for f_i in range(5) for l_i in range(5)]
        journey_pairs = []

    return {
        "product_drift_summary": {
            "total_eligible": n_total_drift,
            "improved_count": n_imp_prod,
            "declined_count": n_dec_prod,
            "stable_count": n_stb_prod,
            "avg_rating_delta": avg_rating_delta,
        },
        "top_improved_products": top_improved,
        "top_declined_products": top_declined,
        "selector_products": selector_products,
        "journey_summary": {
            "total_pairs": total_pairs,
            "improved_count": j_imp,
            "improved_pct": round(j_imp * 100.0 / max(total_pairs, 1), 1),
            "declined_count": j_dec,
            "declined_pct": round(j_dec * 100.0 / max(total_pairs, 1), 1),
            "unchanged_count": j_unc,
            "unchanged_pct": round(j_unc * 100.0 / max(total_pairs, 1), 1),
            "changed_count": j_changed,
            "both_usable_count": j_both_text,
            "changed_with_text_count": j_changed_text,
            "avg_days_gap": avg_days_gap,
            "lazada_notice": src_norm == "lazada",
        },
        "transition_matrix": transition_matrix,
        "journey_pairs": journey_pairs,
    }


@app.get("/api/product/{product_id}/drift-timeline")
def get_product_drift_timeline(product_id: str) -> Dict[str, Any]:
    """Chuỗi biến động điểm sao trung bình & % tiêu cực theo từng Quý của 1 sản phẩm cụ thể."""
    df = STORE.df_reviews[
        (STORE.df_reviews["product_id"] == str(product_id)) & (STORE.df_reviews["created_at"].notna())
    ].copy()
    if df.empty:
        return {"product_id": product_id, "product_name": "", "timeline": []}

    prod_name = str(df["product_name"].iloc[0])
    df["quarter"] = df["created_at"].dt.to_period("Q").astype(str)
    grp = (
        df.groupby("quarter", as_index=False)
        .agg(
            total_reviews=("review_id", "count"),
            avg_rating=("rating", "mean"),
            neg_count=("label_final", lambda s: int((s == "negative").sum())),
            pos_count=("label_final", lambda s: int((s == "positive").sum())),
        )
        .sort_values("quarter")
    )
    grp["avg_rating"] = grp["avg_rating"].round(2)
    grp["negative_pct"] = (grp["neg_count"] * 100.0 / grp["total_reviews"]).round(1)
    grp["positive_pct"] = (grp["pos_count"] * 100.0 / grp["total_reviews"]).round(1)

    return {
        "product_id": str(product_id),
        "product_name": prod_name,
        "total_reviews": int(len(df)),
        "timeline": grp[["quarter", "total_reviews", "avg_rating", "negative_pct", "positive_pct"]].to_dict(
            orient="records"
        ),
    }


@app.get("/api/models")
def get_models_evaluation() -> Dict[str, Any]:
    """Trả về thông tin Model Registry, kết quả so sánh Scikit-learn vs Spark MLlib và Confusion Matrix."""
    active_info = {}
    if STORE.model_metadata.get("models"):
        active_info = STORE.model_metadata["models"][-1]
    return {
        "active_model": active_info,
        "evaluation_report": STORE.eval_report,
        "spark_mllib_report": STORE.spark_eval_report,
        "dq_summary": STORE.dq_report.get("summary", {}),
    }


@app.post("/api/predict")
def predict_live_sentiment(req: PredictRequest) -> Dict[str, Any]:
    """Live AI Sentiment Sandbox: Dự đoán cảm xúc trực tiếp cho văn bản bất kỳ + giải thích Ma trận quyết định."""
    text = (req.text or "").strip()
    if not text:
        raise HTTPException(status_code=400, detail="Vui lòng nhập nội dung đánh giá.")
    if STORE.pipeline is None:
        raise HTTPException(status_code=500, detail="Mô hình chưa được nạp.")

    rating = max(1, min(5, int(req.rating)))
    label_weak = "positive" if rating >= 4 else ("neutral" if rating == 3 else "negative")

    pred_label = str(STORE.pipeline.predict([text])[0])
    probs = {"negative": 0.0, "neutral": 0.0, "positive": 0.0}
    confidence = 1.0

    if hasattr(STORE.pipeline, "predict_proba"):
        proba_arr = STORE.pipeline.predict_proba([text])[0]
        classes = list(STORE.pipeline.classes_)
        for cls_name, p_val in zip(classes, proba_arr):
            probs[str(cls_name)] = round(float(p_val) * 100.0, 2)
        confidence = round(float(np.max(proba_arr)), 4)

    words = text.split()
    weak_prob = probs.get(label_weak, 0.0) / 100.0
    if len(words) < 3:
        label_final = label_weak
        decision_rule = "Nội dung quá ngắn (dưới 3 từ) nên hệ thống ưu tiên theo số sao khách chọn"
        is_noisy = False
    elif confidence >= 0.60:
        label_final = pred_label
        if label_weak != pred_label:
            decision_rule = (
                f"Phát hiện mâu thuẫn giữa số sao và nội dung (độ tin cậy {confidence*100:.1f}%) "
                f"— hệ thống ưu tiên kết quả theo nội dung chữ"
            )
        else:
            decision_rule = f"Số sao và nội dung đồng thuận với độ tin cậy cao ({confidence*100:.1f}%)"
        is_noisy = False
    elif label_weak == pred_label:
        label_final = label_weak
        decision_rule = f"Số sao và nội dung đồng thuận (độ tin cậy {confidence*100:.1f}%)"
        is_noisy = False
    elif weak_prob < 0.15:
        label_final = pred_label
        decision_rule = (
            f"Nội dung không khớp với số sao (khả năng đồng thuận chỉ {weak_prob*100:.1f}%) "
            f"— ưu tiên theo nội dung chữ và chờ Gemini thẩm định thêm"
        )
        is_noisy = True
    else:
        label_final = label_weak
        decision_rule = (
            f"Có dấu hiệu mâu thuẫn giữa số sao và nội dung nhưng độ tin cậy chưa cao ({confidence*100:.1f}%) "
            f"— tạm giữ theo số sao và chờ Gemini thẩm định"
        )
        is_noisy = True

    return {
        "input_text": text,
        "word_count": len(words),
        "rating": rating,
        "label_weak": label_weak,
        "label_text": pred_label,
        "confidence_score": confidence,
        "probabilities": probs,
        "label_final": label_final,
        "is_conflict": label_weak != label_final,
        "is_noisy": is_noisy,
        "decision_rule": decision_rule,
    }


SANDBOX_GEMINI_LABELS_PATH = ROOT_DIR / "data" / "silver" / "sandbox_gemini_labels.parquet"
GEMINI_REST_URL = "https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent?key={api_key}"


class GeminiVerifyRequest(BaseModel):
    text: str
    rating: int = 5
    save_to_dataset: bool = False


def _save_sandbox_gemini_label(record: Dict[str, Any]) -> int:
    """Lưu kết quả thẩm định Sandbox vào file Parquet riêng biệt, không chạm vào bảng kinh doanh thật."""
    SANDBOX_GEMINI_LABELS_PATH.parent.mkdir(parents=True, exist_ok=True)
    new_row = pd.DataFrame([record])
    if SANDBOX_GEMINI_LABELS_PATH.exists():
        existing = pd.read_parquet(SANDBOX_GEMINI_LABELS_PATH)
        combined = pd.concat([existing, new_row], ignore_index=True)
        # Loại trùng theo nội dung chuẩn hóa + số sao (giữ bản mới nhất)
        combined["_dedup_key"] = (
            combined["content_clean"].astype(str).str.strip().str.lower()
            + "|"
            + combined["rating"].astype(str)
        )
        combined = combined.drop_duplicates(subset=["_dedup_key"], keep="last").drop(columns=["_dedup_key"])
    else:
        combined = new_row

    combined.to_parquet(SANDBOX_GEMINI_LABELS_PATH, index=False)
    return int(len(combined))


def _call_gemini_single(text: str, rating: int, api_key: str) -> Dict[str, str]:
    """Gọi Gemini API thẩm định 1 câu đánh giá tiếng Việt và trả về nhãn + lý do ngắn gọn."""
    prompt = (
        "Bạn là chuyên gia phân tích cảm xúc đánh giá sản phẩm thương mại điện tử tiếng Việt.\n"
        "Hãy thẩm định cảm xúc thực sự của nội dung bình luận sau (chú ý câu 2 vế đối lập, phủ định, mỉa mai):\n"
        f"- Số sao khách chọn: {rating}/5\n"
        f"- Nội dung bình luận: \"{text}\"\n\n"
        "Quy tắc phân loại:\n"
        "- 'positive': hài lòng, khen chất lượng/dịch vụ.\n"
        "- 'negative': phàn nàn, sản phẩm lỗi/hỏng, thất vọng, không hài lòng.\n"
        "- 'neutral': trung tính, mô tả khách quan hoặc vừa khen vừa chê ở mức cân bằng.\n\n"
        "Chỉ trả về đúng 1 JSON object theo mẫu:\n"
        '{"sentiment": "positive"|"neutral"|"negative", "reason": "Giải thích ngắn gọn 1 câu bằng tiếng Việt, tự nhiên, không dùng thuật ngữ lập trình"}'
    )
    payload = {
        "contents": [{"role": "user", "parts": [{"text": prompt}]}],
        "generationConfig": {
            "temperature": 0.0,
            "responseMimeType": "application/json",
        },
    }

    env_model = (os.getenv("GEMINI_MODEL") or "").strip()
    candidate_models = [
        m
        for m in [env_model, "gemini-flash-lite-latest", "gemini-3.1-flash-lite-preview", "gemini-3-flash-preview"]
        if m
    ]
    # Loại trùng thứ tự
    seen: set[str] = set()
    models_to_try = [m for m in candidate_models if not (m in seen or seen.add(m))]

    last_status = 503
    for model_name in models_to_try:
        try:
            resp = requests.post(
                GEMINI_REST_URL.format(model=model_name, api_key=api_key),
                headers={"Content-Type": "application/json"},
                json=payload,
                timeout=20,
            )
            last_status = resp.status_code
            if resp.status_code == 200:
                data = resp.json()
                raw_text = data["candidates"][0]["content"]["parts"][0]["text"]
                parsed = json.loads(raw_text)
                if isinstance(parsed, list) and parsed:
                    parsed = parsed[0]
                sentiment = str(parsed.get("sentiment", "")).strip().lower()
                if sentiment not in {"positive", "neutral", "negative"}:
                    continue
                reason = str(parsed.get("reason", "")).strip() or "Đã được Gemini thẩm định ngữ nghĩa."
                return {"sentiment": sentiment, "reason": reason, "model_used": model_name}
            if resp.status_code in {429, 503, 404}:
                logger.warning("Gemini model %s trả về HTTP %d, thử model dự phòng...", model_name, resp.status_code)
                continue
            logger.error("Lỗi HTTP %d từ Gemini API: %s", resp.status_code, resp.text[:200])
        except Exception as exc:
            logger.warning("Lỗi kết nối Gemini model %s: %s", model_name, exc)

    if last_status == 429:
        raise HTTPException(
            status_code=429,
            detail="Hạn mức gọi Gemini API tạm thời đã hết, vui lòng thử lại sau ít phút.",
        )
    raise HTTPException(
        status_code=503,
        detail="Không thể kết nối tới Gemini lúc này, vui lòng thử lại sau.",
    )


@app.post("/api/verify-gemini")
def verify_with_gemini(req: GeminiVerifyRequest) -> Dict[str, Any]:
    """Thẩm định trực tiếp 1 câu đánh giá bằng Gemini và tùy chọn lưu vào file dữ liệu bổ sung riêng biệt."""
    text = (req.text or "").strip()
    if not text:
        raise HTTPException(status_code=400, detail="Vui lòng nhập nội dung đánh giá.")

    api_key = (os.getenv("GEMINI_API_KEY") or "").strip()
    if not api_key:
        raise HTTPException(
            status_code=503,
            detail="Hệ thống chưa được cấu hình khóa Gemini API để thẩm định trực tiếp.",
        )

    rating = max(1, min(5, int(req.rating)))
    label_weak = "positive" if rating >= 4 else ("neutral" if rating == 3 else "negative")

    result = _call_gemini_single(text=text, rating=rating, api_key=api_key)
    label_gemini = result["sentiment"]
    reason = result["reason"]
    model_used = result["model_used"]
    is_conflict = label_weak != label_gemini

    saved = False
    saved_path: Optional[str] = None
    total_saved = 0

    if req.save_to_dataset:
        total_saved = _save_sandbox_gemini_label(
            {
                "verified_at": datetime.now(timezone.utc).isoformat(),
                "source": "sandbox_gemini",
                "rating": rating,
                "content_clean": text,
                "label_weak": label_weak,
                "label_gemini": label_gemini,
                "is_conflict": is_conflict,
                "reason": reason,
                "model_used": model_used,
            }
        )
        saved = True
        saved_path = "data/silver/sandbox_gemini_labels.parquet"

    return {
        "input_text": text,
        "rating": rating,
        "label_weak": label_weak,
        "label_gemini": label_gemini,
        "is_conflict": is_conflict,
        "reason": reason,
        "model_used": model_used,
        "saved": saved,
        "saved_path": saved_path,
        "total_saved_records": total_saved,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Khởi chạy Dashboard Phân tích Cảm xúc (Anfra-Style BI).")
    parser.add_argument("--host", default="127.0.0.1", help="Host lắng nghe (mặc định: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8501, help="Cổng lắng nghe (mặc định: 8501)")
    parser.add_argument("--no-browser", action="store_true", help="Không tự động mở trình duyệt")
    args = parser.parse_args()

    STORE.load_all()
    url = f"http://{args.host}:{args.port}"
    logger.info("🚀 Dashboard đang chạy tại: %s", url)

    if not args.no_browser:
        Timer(1.2, lambda: webbrowser.open(url)).start()

    uvicorn.run(app, host=args.host, port=args.port, log_level="info")


if __name__ == "__main__":
    main()
