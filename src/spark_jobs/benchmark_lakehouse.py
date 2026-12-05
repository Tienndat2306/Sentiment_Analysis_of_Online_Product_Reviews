"""
Lakehouse Benchmark: Plain Parquet vs. Delta Lake (Open Table Format)
=====================================================================
Đo đạc định lượng trên chính tập dữ liệu thật 225,659 đánh giá (data/gold/gold_reviews.parquet):
1. Dung lượng lưu trữ & Tỷ lệ nén sau Z-ORDER (`product_id`, `created_at`).
2. Small Files Problem & Compaction: mô phỏng 10 ngày nạp incremental rồi chạy `OPTIMIZE`.
3. Incremental Upsert (`MERGE INTO`) vs Full Overwrite (Parquet): cập nhật 500 dòng + chèn 500 dòng mới.
4. Thời gian truy vấn lọc sản phẩm (`product_id`) trên Parquet vs Delta trước & sau Z-ORDER.
5. Kiểm chứng thực tế Time Travel (`versionAsOf`), `RESTORE` rollback và Schema Evolution (`merge_schema=True`).

Kết quả được lưu tại: `data/gold/lakehouse_benchmark.json`
"""

from __future__ import annotations

import json
import logging
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict

if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except Exception:
        pass

ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import pandas as pd
import pyarrow.parquet as pq
from deltalake import DeltaTable

from src.spark_jobs.delta_lakehouse import (
    compact_and_optimize_delta,
    get_table_history,
    read_delta_table,
    restore_delta_version,
    upsert_reviews_delta,
    write_delta_table,
)

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("LakehouseBenchmark")


def _dir_active_size_bytes(delta_path: Path) -> int:
    dt = DeltaTable(str(delta_path))
    total = 0
    for uri in dt.file_uris():
        p = Path(uri.replace("file:///", "").replace("file://", ""))
        if p.exists():
            total += p.stat().st_size
    return total


def run_benchmark(
    gold_parquet_path: Path = ROOT_DIR / "data" / "gold" / "gold_reviews.parquet",
    output_json_path: Path = ROOT_DIR / "data" / "gold" / "lakehouse_benchmark.json",
) -> Dict[str, Any]:
    logger.info("Đang nạp dữ liệu thật từ %s ...", gold_parquet_path)
    df_full = pd.read_parquet(gold_parquet_path)
    total_rows = len(df_full)
    top_product_id = str(df_full["product_id"].value_counts().index[0])
    logger.info("Tổng số dòng benchmark: %d | Sản phẩm test query: %s", total_rows, top_product_id)

    # Tách 220,659 dòng gốc + 5,000 dòng incremental (chia thành 10 batch x 500 dòng)
    df_base = df_full.iloc[:-5000].copy()
    df_inc_pool = df_full.iloc[-5000:].copy()

    # Tạo 1 batch MERGE gồm 500 dòng cập nhật (từ df_base) + 500 dòng chèn mới (từ df_inc_pool)
    df_updates = df_base.iloc[:500].copy()
    df_updates["prediction_source"] = "gemini_verified_recheck"
    df_inserts = df_inc_pool.iloc[:500].copy()
    df_merge_batch = pd.concat([df_updates, df_inserts], ignore_index=True)

    with tempfile.TemporaryDirectory(prefix="delta_bench_") as tmp:
        tmp_dir = Path(tmp)
        parquet_file = tmp_dir / "gold_plain.parquet"
        delta_dir = tmp_dir / "gold_delta"

        # 1. Baseline Write: Parquet Full Write vs Delta Initial Write
        t0 = time.perf_counter()
        df_base.to_parquet(parquet_file, index=False, compression="snappy")
        parquet_write_sec = round(time.perf_counter() - t0, 4)
        parquet_size_mb = round(parquet_file.stat().st_size / (1024 * 1024), 2)

        t0 = time.perf_counter()
        write_delta_table(df_base, delta_dir, mode="overwrite", partition_by=["source"])
        delta_init_write_sec = round(time.perf_counter() - t0, 4)
        delta_init_size_mb = round(_dir_active_size_bytes(delta_dir) / (1024 * 1024), 2)

        # 2. Incremental Write: Plain Parquet Full Overwrite vs Delta MERGE (500 update + 500 insert)
        t0 = time.perf_counter()
        df_parquet_merged = (
            pd.concat([df_base, df_merge_batch], ignore_index=True)
            .drop_duplicates(subset=["source", "review_id"], keep="last")
        )
        df_parquet_merged.to_parquet(parquet_file, index=False, compression="snappy")
        parquet_upsert_overwrite_sec = round(time.perf_counter() - t0, 4)

        t0 = time.perf_counter()
        merge_res = upsert_reviews_delta(
            delta_dir, df_merge_batch, key_columns=("source", "review_id"), merge_schema=False
        )
        delta_merge_sec = round(time.perf_counter() - t0, 4)

        # 3. Simulate Small Files Problem (9 additional small daily appends = 4,500 rows)
        for i in range(1, 10):
            chunk = df_inc_pool.iloc[i * 500 : (i + 1) * 500]
            write_delta_table(chunk, delta_dir, mode="append", partition_by=["source"])

        dt_before_opt = DeltaTable(str(delta_dir))
        files_before_compaction = len(dt_before_opt.file_uris())

        # Query latency BEFORE Compaction / Z-Order (average of 5 runs)
        t0 = time.perf_counter()
        for _ in range(5):
            _ = pd.read_parquet(parquet_file, filters=[("product_id", "==", top_product_id)])
        parquet_query_ms = round(((time.perf_counter() - t0) / 5) * 1000, 2)

        t0 = time.perf_counter()
        for _ in range(5):
            _ = read_delta_table(delta_dir, filters=[("product_id", "==", top_product_id)])
        delta_query_before_opt_ms = round(((time.perf_counter() - t0) / 5) * 1000, 2)

        # 4. Run Compaction + Z-ORDER by (product_id, created_at)
        t0 = time.perf_counter()
        opt_res = compact_and_optimize_delta(delta_dir, zorder_columns=["product_id", "created_at"])
        optimize_sec = round(time.perf_counter() - t0, 4)
        files_after_compaction = opt_res["files_after"]
        delta_zorder_size_mb = round(_dir_active_size_bytes(delta_dir) / (1024 * 1024), 2)

        t0 = time.perf_counter()
        for _ in range(5):
            _ = read_delta_table(delta_dir, filters=[("product_id", "==", top_product_id)])
        delta_query_after_opt_ms = round(((time.perf_counter() - t0) / 5) * 1000, 2)

        # 5. Schema Evolution + Time Travel + Rollback Verification
        df_evolved = df_updates.iloc[:10].copy()
        df_evolved["lakehouse_audit_tag"] = "verified_v2"
        evo_res = upsert_reviews_delta(
            delta_dir, df_evolved, key_columns=("source", "review_id"), merge_schema=True
        )
        v_evolved = evo_res["version"]
        cols_v0 = len(read_delta_table(delta_dir, version=0).columns)
        cols_evolved = len(read_delta_table(delta_dir, version=v_evolved).columns)
        rows_v0 = len(read_delta_table(delta_dir, version=0, columns=["review_id"]))
        rows_current = len(read_delta_table(delta_dir, version=v_evolved, columns=["review_id"]))

        restore_res = restore_delta_version(delta_dir, version=0)
        rows_after_restore = len(read_delta_table(delta_dir, columns=["review_id"]))
        history_len = len(get_table_history(delta_dir, limit=30))

    report: Dict[str, Any] = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "dataset_rows": total_rows,
        "engine": "Delta Lake (deltalake 1.7.0 / Open Table Format)",
        "storage_and_compression": {
            "plain_parquet_size_mb": parquet_size_mb,
            "delta_initial_size_mb": delta_init_size_mb,
            "delta_after_zorder_size_mb": delta_zorder_size_mb,
            "size_reduction_pct_vs_parquet": round(
                (1.0 - delta_zorder_size_mb / parquet_size_mb) * 100, 2
            ),
        },
        "write_and_upsert_benchmark": {
            "parquet_initial_write_sec": parquet_write_sec,
            "delta_initial_write_sec": delta_init_write_sec,
            "parquet_full_overwrite_for_1k_changes_sec": parquet_upsert_overwrite_sec,
            "delta_acid_merge_for_1k_changes_sec": delta_merge_sec,
            "merge_metrics": merge_res.get("merge_metrics", {}),
        },
        "compaction_and_query_benchmark": {
            "target_product_id": top_product_id,
            "active_files_before_compaction": files_before_compaction,
            "active_files_after_compaction": files_after_compaction,
            "small_files_reduction_pct": round(
                (1.0 - files_after_compaction / max(files_before_compaction, 1)) * 100, 2
            ),
            "optimize_zorder_duration_sec": optimize_sec,
            "parquet_product_filter_query_ms": parquet_query_ms,
            "delta_query_before_zorder_ms": delta_query_before_opt_ms,
            "delta_query_after_zorder_ms": delta_query_after_opt_ms,
        },
        "lakehouse_capabilities_verified": {
            "acid_time_travel": {
                "version_0_rows": rows_v0,
                "latest_version_rows": rows_current,
                "restored_to_v0_rows": rows_after_restore,
                "restore_new_version": restore_res["new_version"],
                "total_audit_commits": history_len,
            },
            "schema_evolution": {
                "columns_at_v0": cols_v0,
                "columns_after_merge_schema": cols_evolved,
                "new_column_added": "lakehouse_audit_tag",
            },
        },
    }

    output_json_path.parent.mkdir(parents=True, exist_ok=True)
    output_json_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    logger.info("✔ Đã lưu báo cáo Benchmark tại: %s", output_json_path)
    return report


if __name__ == "__main__":
    result = run_benchmark()
    print(json.dumps(result, indent=2, ensure_ascii=False))
