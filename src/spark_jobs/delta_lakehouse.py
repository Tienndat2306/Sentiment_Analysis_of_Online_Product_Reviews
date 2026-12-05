"""
Delta Lakehouse Management Layer (Open Table Format — ACID, MERGE, Time Travel, Schema Evolution, Compaction)
=============================================================================================================
Nâng cấp tầng lưu trữ từ Parquet tĩnh sang chuẩn Delta Lake (Open Table Format `_delta_log/`),
giữ nguyên 100% tương thích ngược với các file Parquet hiện có:

Tính năng chính:
1. Chuyển đổi bảng Parquet (Silver & Gold + 5 Gold Data Marts) sang Delta Table chuẩn ACID.
2. Incremental Upsert (`MERGE INTO`) theo khóa tổng hợp `(source, review_id)` tránh ghi đè toàn bộ bảng.
3. Schema Evolution (`schema_mode="merge"` / `merge_schema=True`) cho phép tự động mở rộng cột mới.
4. Time Travel (`versionAsOf`) & `RESTORE` khôi phục phiên bản trước khi có lỗi dữ liệu.
5. Compaction (`OPTIMIZE` + `Z-ORDER`) xử lý Small Files Problem & `VACUUM` dọn snapshot cũ.

Cách sử dụng:
    # Chuyển đổi toàn bộ Silver & Gold Parquet sang Delta Table và chạy Compaction
    python src/spark_jobs/delta_lakehouse.py --migrate --optimize
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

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
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
from deltalake import DeltaTable, write_deltalake

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("DeltaLakehouse")


# Danh sách ánh xạ các bảng Parquet -> Delta Table (giữ nguyên file Parquet gốc)
LAKEHOUSE_TABLES: Dict[str, Dict[str, Any]] = {
    "silver_reviews": {
        "parquet": "data/silver/reviews.parquet",
        "delta": "data/silver/reviews_delta",
        "partition_by": ["source"],
        "zorder_cols": ["product_id", "created_at"],
    },
    "gold_reviews": {
        "parquet": "data/gold/gold_reviews.parquet",
        "delta": "data/gold/gold_reviews_delta",
        "partition_by": ["source"],
        "zorder_cols": ["product_id", "created_at"],
    },
    "trends_by_product": {
        "parquet": "data/gold/trends_by_product.parquet",
        "delta": "data/gold/trends_by_product_delta",
        "partition_by": None,
        "zorder_cols": None,
    },
    "trends_by_time": {
        "parquet": "data/gold/trends_by_time.parquet",
        "delta": "data/gold/trends_by_time_delta",
        "partition_by": None,
        "zorder_cols": None,
    },
    "trends_by_customer": {
        "parquet": "data/gold/trends_by_customer.parquet",
        "delta": "data/gold/trends_by_customer_delta",
        "partition_by": None,
        "zorder_cols": None,
    },
    "trends_by_price_tier": {
        "parquet": "data/gold/trends_by_price_tier.parquet",
        "delta": "data/gold/trends_by_price_tier_delta",
        "partition_by": None,
        "zorder_cols": None,
    },
    "trends_by_category": {
        "parquet": "data/gold/trends_by_category.parquet",
        "delta": "data/gold/trends_by_category_delta",
        "partition_by": None,
        "zorder_cols": None,
    },
}


def _to_delta_arrow_table(data: pd.DataFrame | pa.Table) -> pa.Table:
    """Chuyển đổi Pandas/PyArrow Table sang Arrow Table tương thích Delta Lake (ép kiểu cột toàn NULL sang string)."""
    table = pa.Table.from_pandas(data, preserve_index=False) if isinstance(data, pd.DataFrame) else data
    new_fields = []
    new_columns = []
    for idx, field in enumerate(table.schema):
        col = table.column(idx)
        if pa.types.is_null(field.type):
            new_fields.append(pa.field(field.name, pa.string(), nullable=True))
            new_columns.append(col.cast(pa.string()))
        elif pa.types.is_timestamp(field.type) and field.type.unit == "ns":
            # Delta Lake protocol chuẩn hóa timestamp về microsecond (us)
            target_type = pa.timestamp("us", tz=field.type.tz)
            new_fields.append(pa.field(field.name, target_type, nullable=field.nullable))
            new_columns.append(col.cast(target_type))
        else:
            new_fields.append(field)
            new_columns.append(col)
    return pa.Table.from_arrays(new_columns, schema=pa.schema(new_fields))


def is_delta_table(table_path: str | Path) -> bool:
    """Kiểm tra thư mục có phải là một Delta Table hợp lệ (chứa `_delta_log`) hay không."""
    p = Path(table_path)
    return p.is_dir() and (p / "_delta_log").is_dir()


def write_delta_table(
    data: pd.DataFrame | pa.Table,
    delta_path: str | Path,
    mode: str = "overwrite",
    partition_by: Optional[Sequence[str]] = None,
    schema_mode: Optional[str] = None,
) -> Dict[str, Any]:
    """Ghi dữ liệu vào bảng Delta Lake (hỗ trợ mode='overwrite'/'append' và schema_mode='merge')."""
    target = Path(delta_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    arrow_table = _to_delta_arrow_table(data)

    kwargs: Dict[str, Any] = {"mode": mode}
    if partition_by:
        kwargs["partition_by"] = list(partition_by)
    if schema_mode:
        kwargs["schema_mode"] = schema_mode

    write_deltalake(str(target), arrow_table, **kwargs)
    dt = DeltaTable(str(target))
    return {
        "table_path": str(target),
        "version": dt.version(),
        "num_rows_written": arrow_table.num_rows,
        "num_active_files": len(dt.file_uris()),
    }


def upsert_reviews_delta(
    delta_path: str | Path,
    incoming_df: pd.DataFrame | pa.Table,
    key_columns: Sequence[str] = ("source", "review_id"),
    merge_schema: bool = True,
) -> Dict[str, Any]:
    """
    Thực hiện Incremental Upsert (`MERGE INTO`) vào bảng Delta Lake theo khóa định danh.
    - Bản ghi trùng khóa: cập nhật toàn bộ cột mới (ví dụ nhãn sau khi Gemini thẩm định lại).
    - Bản ghi mới: chèn mới mà không phải ghi đè toàn bộ bảng.
    - `merge_schema=True`: tự động mở rộng schema nếu nguồn mới có thêm cột (Schema Evolution).
    """
    target = Path(delta_path)
    source_table = _to_delta_arrow_table(incoming_df)

    if not is_delta_table(target):
        return write_delta_table(source_table, target, mode="overwrite")

    dt = DeltaTable(str(target))
    predicate = " AND ".join([f"t.{col} = s.{col}" for col in key_columns])

    metrics = (
        dt.merge(
            source=source_table,
            predicate=predicate,
            source_alias="s",
            target_alias="t",
            merge_schema=merge_schema,
        )
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute()
    )
    dt.update_incremental()
    return {
        "table_path": str(target),
        "version": dt.version(),
        "merge_metrics": metrics,
        "num_active_files": len(dt.file_uris()),
    }


def _build_arrow_filter(dataset_schema: pa.Schema, filters: List[Any]) -> Any:
    """Chuyển danh sách filter `(col, op, val)` sang PyArrow Expression tương thích cả `string` và `string_view`."""
    expr = None
    for col, op, val in filters:
        field_type = dataset_schema.field(col).type if col in dataset_schema.names else None
        f = ds.field(col)
        if field_type is not None and (
            pa.types.is_string_view(field_type)
            or pa.types.is_large_string(field_type)
            or pa.types.is_string(field_type)
        ):
            f = f.cast(pa.string())
            scalar = pa.scalar(str(val), type=pa.string())
        else:
            scalar = pa.scalar(val, type=field_type) if field_type is not None else val
        if op in ("=", "=="):
            cond = f == scalar
        elif op == "!=":
            cond = f != scalar
        elif op == ">":
            cond = f > scalar
        elif op == ">=":
            cond = f >= scalar
        elif op == "<":
            cond = f < scalar
        elif op == "<=":
            cond = f <= scalar
        else:
            raise ValueError(f"Toán tử filter chưa được hỗ trợ: {op}")
        expr = cond if expr is None else (expr & cond)
    return expr


def read_delta_table(
    delta_path: str | Path,
    version: Optional[int] = None,
    columns: Optional[List[str]] = None,
    filters: Optional[List[Any]] = None,
) -> pd.DataFrame:
    """Đọc bảng Delta Lake sang Pandas DataFrame (hỗ trợ Time Travel qua `version` và lọc đẩy xuống Parquet)."""
    dt = DeltaTable(str(delta_path), version=version)
    if filters:
        dataset = dt.to_pyarrow_dataset()
        expr = _build_arrow_filter(dataset.schema, filters)
        return dataset.to_table(columns=columns, filter=expr).to_pandas()
    return dt.to_pandas(columns=columns)


def get_table_history(delta_path: str | Path, limit: Optional[int] = 20) -> List[Dict[str, Any]]:
    """Trả về lịch sử commit ACID (`_delta_log`) phục vụ kiểm toán và Time Travel."""
    dt = DeltaTable(str(delta_path))
    return list(dt.history(limit=limit))


def restore_delta_version(delta_path: str | Path, version: int) -> Dict[str, Any]:
    """Khôi phục bảng Delta về một phiên bản lịch sử (`RESTORE TABLE ... TO VERSION AS OF`)."""
    dt = DeltaTable(str(delta_path))
    restore_metrics = dt.restore(version)
    return {
        "table_path": str(delta_path),
        "restored_to_version": version,
        "new_version": dt.version(),
        "metrics": restore_metrics,
    }


def compact_and_optimize_delta(
    delta_path: str | Path,
    zorder_columns: Optional[Sequence[str]] = None,
) -> Dict[str, Any]:
    """
    Thực hiện Compaction (`OPTIMIZE`) gom các file nhỏ (Small Files Problem),
    và tùy chọn `Z-ORDER` để đồng định vị dữ liệu tăng tốc Data Skipping.
    """
    dt = DeltaTable(str(delta_path))
    files_before = len(dt.file_uris())

    if zorder_columns:
        opt_metrics = dt.optimize.z_order(list(zorder_columns))
    else:
        opt_metrics = dt.optimize.compact()

    dt.update_incremental()
    files_after = len(dt.file_uris())
    return {
        "table_path": str(delta_path),
        "version": dt.version(),
        "files_before": files_before,
        "files_after": files_after,
        "zorder_columns": list(zorder_columns) if zorder_columns else [],
        "optimize_metrics": opt_metrics,
    }


def vacuum_delta_table(
    delta_path: str | Path,
    retention_hours: int = 168,
    dry_run: bool = False,
) -> List[str]:
    """Dọn dẹp các file dữ liệu cũ không còn được tham chiếu bởi phiên bản hiện tại."""
    dt = DeltaTable(str(delta_path))
    return dt.vacuum(
        retention_hours=retention_hours,
        enforce_retention_duration=retention_hours >= 168,
        dry_run=dry_run,
    )


def migrate_all_parquet_to_delta(
    root_dir: Path = ROOT_DIR,
    run_optimize: bool = False,
) -> Dict[str, Any]:
    """Chuyển đổi toàn bộ các bảng Silver & Gold Parquet sang Delta Table (giữ nguyên file Parquet cũ)."""
    results: Dict[str, Any] = {}
    for name, spec in LAKEHOUSE_TABLES.items():
        parquet_path = root_dir / spec["parquet"]
        delta_path = root_dir / spec["delta"]
        if not parquet_path.exists():
            logger.warning("Bỏ qua [%s]: không tìm thấy %s", name, parquet_path)
            continue

        logger.info("Đang chuyển đổi [%s]: %s -> %s", name, parquet_path.name, delta_path)
        table = pq.read_table(parquet_path)
        info = write_delta_table(
            data=table,
            delta_path=delta_path,
            mode="overwrite",
            partition_by=spec.get("partition_by"),
            schema_mode="overwrite",
        )
        if run_optimize and spec.get("zorder_cols"):
            opt_info = compact_and_optimize_delta(delta_path, zorder_columns=spec["zorder_cols"])
            info["optimize"] = opt_info
        results[name] = info
        logger.info(
            "✔ [%s] Delta version=%d | rows=%d | active_files=%d",
            name,
            info["version"],
            info["num_rows_written"],
            info["num_active_files"],
        )
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Quản trị Delta Lakehouse (Migrate, Optimize, History).")
    parser.add_argument("--migrate", action="store_true", help="Chuyển đổi toàn bộ Silver/Gold Parquet sang Delta Lake")
    parser.add_argument("--optimize", action="store_true", help="Chạy Compaction / Z-ORDER sau khi chuyển đổi")
    parser.add_argument("--history", type=str, default=None, help="Xem lịch sử ACID của một Delta Table")
    args = parser.parse_args()

    if args.migrate:
        res = migrate_all_parquet_to_delta(ROOT_DIR, run_optimize=args.optimize)
        print(json.dumps(res, indent=2, ensure_ascii=False, default=str))
    elif args.history:
        hist = get_table_history(args.history)
        print(json.dumps(hist, indent=2, ensure_ascii=False, default=str))
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
