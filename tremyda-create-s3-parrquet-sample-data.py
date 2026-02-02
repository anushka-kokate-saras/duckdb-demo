# lambda_function.py
# Requires AWS SDK for pandas (awswrangler) Lambda Layer.
# Writes generated readings to S3 in Parquet (dataset mode) with partitions.

import json
import random
import time
import datetime as dt
from typing import Any, Dict, List, Optional, Tuple

import boto3
import pandas as pd
import awswrangler as wr


# ------------------ helpers ------------------
def _must(obj: Dict[str, Any], key: str) -> Any:
    if obj is None or key not in obj or obj[key] in (None, ""):
        raise ValueError(f"Missing required field: {key}")
    return obj[key]


def _parse_iso(s: Any) -> Optional[str]:
    if not s:
        return None
    try:
        if isinstance(s, str) and s.endswith("Z"):
            d = dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
        else:
            d = dt.datetime.fromisoformat(str(s))
        return d.astimezone(dt.timezone.utc).isoformat().replace("+00:00", "Z")
    except Exception:
        return None


def _ymd_from_iso(iso_ts: str) -> Tuple[str, str, str]:
    if iso_ts.endswith("Z"):
        d = dt.datetime.fromisoformat(iso_ts.replace("Z", "+00:00"))
    else:
        d = dt.datetime.fromisoformat(iso_ts)
    d = d.astimezone(dt.timezone.utc)
    return str(d.year), str(d.month).zfill(2), str(d.day).zfill(2)


def _iso_from_dataset_date(dataset_date: str) -> str:
    return f"{dataset_date}T00:00:00.000Z"


def _safe_json(obj: Any, max_len: int = 8000) -> Optional[str]:
    try:
        s = json.dumps(obj, separators=(",", ":"), ensure_ascii=False)
        return s if len(s) <= max_len else s[:max_len]
    except Exception:
        return None


def _rng(seed: Optional[int]) -> random.Random:
    r = random.Random()
    if seed is not None:
        r.seed(int(seed))
    return r


# ------------------ normalize values into metrics ------------------
def normalize_metrics(values: Any) -> List[Dict[str, Any]]:
    if not isinstance(values, dict):
        return []

    metrics: List[Dict[str, Any]] = []
    unit_map = values.get("unit") if isinstance(values.get("unit"), dict) else None

    # { value: 10, unit: "bpm" }
    if "value" in values and isinstance(values.get("value"), (int, float)):
        unit = values.get("unit") if isinstance(values.get("unit"), str) else None
        metrics.append({"label": "value", "value": float(values["value"]), "unit": unit})

    # { systolic:125, diastolic:75 } OR dp1..dp5 OR current/voltage
    for k, v in values.items():
        if k == "unit" or k == "value" or k.endswith("_unit"):
            continue
        if isinstance(v, (int, float)):
            unit = None
            u1 = values.get(f"{k}_unit")
            if isinstance(u1, str):
                unit = u1
            elif unit_map and isinstance(unit_map.get(k), str):
                unit = unit_map.get(k)
            metrics.append({"label": str(k), "value": float(v), "unit": unit})

    return metrics


# ------------------ generator ------------------
def gen_record(reading_type: str, ts_iso: str, r: random.Random, seed: Optional[int]) -> Dict[str, Any]:
    session_start = (dt.datetime.fromisoformat(ts_iso.replace("Z", "+00:00")) - dt.timedelta(minutes=5)).astimezone(
        dt.timezone.utc
    ).isoformat().replace("+00:00", "Z")

    if reading_type == "blood_pressure":
        return {
            "timestamp": ts_iso,
            "values": {"systolic": r.randint(95, 145), "diastolic": r.randint(55, 95)},
            "metadata": {"sessionStart": session_start, "sessionEnd": ts_iso},
        }
    if reading_type == "heart_rate":
        return {
            "timestamp": ts_iso,
            "values": {"value": r.randint(45, 140), "unit": "bpm"},
            "metadata": {"sessionStart": session_start, "sessionEnd": ts_iso},
        }
    if reading_type == "step_count":
        return {
            "timestamp": ts_iso,
            "values": {"value": r.randint(0, 3000), "unit": "count"},
            "metadata": {"sessionStart": session_start, "sessionEnd": ts_iso},
        }
    if reading_type == "medical":
        return {
            "timestamp": ts_iso,
            "values": {
                "current": round(r.uniform(90.0, 180.0), 2),
                "voltage": round(r.uniform(250.0, 400.0), 2),
                "current_unit": "mA",
                "voltage_unit": "V",
            },
            "metadata": {"batchId": f"batch-{str(seed or 1).zfill(3)}"},
        }
    if reading_type == "generic":
        dp = {
            "dp1": round(r.uniform(0.0, 10.0), 2),
            "dp2": round(r.uniform(0.0, 10.0), 2),
            "dp3": round(r.uniform(0.0, 10.0), 2),
            "dp4": round(r.uniform(0.0, 10.0), 2),
            "dp5": round(r.uniform(0.0, 10.0), 2),
        }
        return {
            "timestamp": ts_iso,
            "values": {**dp, "unit": {"dp1": "V", "dp2": "A", "dp3": "Ω", "dp4": "L", "dp5": "g"}},
            "metadata": {"experiment_phase": "generated"},
        }

    raise ValueError(f"Unsupported readingType for generator: {reading_type}")


# ------------------ s3 write (with debug healthcheck) ------------------
def write_batch_to_s3(
    df: pd.DataFrame,
    base_path: str,
    partition_cols: List[str],
    bucket: str,
    prefix: str,
) -> None:
    s3 = boto3.client("s3")

    # Connectivity test
    test_prefix = (prefix or "").strip("/")
    test_key = f"{test_prefix}/_debug/healthcheck-{dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%S')}.txt".lstrip(
        "/"
    )
    print("[S3TEST] putting object", f"s3://{bucket}/{test_key}")
    t0 = time.monotonic()
    s3.put_object(Bucket=bucket, Key=test_key, Body=b"ok")
    print(f"[S3TEST] done in {time.monotonic()-t0:.2f}s")

    # Parquet write
    print(f"[WRITE] rows={len(df)} base_path={base_path} partitions={partition_cols}")
    t0 = time.monotonic()
    try:
        wr.s3.to_parquet(
            df=df,
            path=base_path,
            dataset=True,
            mode="append",
            partition_cols=partition_cols,
            compression="snappy",
            use_threads=False,  # keep false while debugging
        )
        print(f"[WRITE] success in {time.monotonic() - t0:.2f}s")
    except Exception as e:
        print(f"[WRITE][ERROR] {repr(e)}")
        raise


# ------------------ Lambda handler ------------------
def lambda_handler(event, _context):
    start = time.monotonic()

    # --- basic config ---
    s3_cfg = event.get("s3") or {}
    bucket = _must(s3_cfg, "bucket")
    prefix = (s3_cfg.get("prefix") or "").strip("/")
    base_path = f"s3://{bucket}/{prefix}/" if prefix else f"s3://{bucket}/"

    context = _must(event, "context")
    payload = _must(event, "payload")
    controls = event.get("controls") or {}

    # --- logging: header ---
    print("[START] event received")
    print(f"[CFG] base_path={base_path}")
    print(
        f"[CFG] root={context.get('rootHierarchyId')} local={context.get('localHierarchyId')} path={context.get('path')}"
    )
    print(f"[CFG] deviceId={context.get('deviceId')} subjectId={context.get('subjectId')}")
    print(f"[CFG] readingType={payload.get('readingType')} deviceType={payload.get('deviceType')} source={payload.get('source')}")
    print(f"[CFG] controls={json.dumps(controls)[:2000]}")

    reading_type = _must(payload, "readingType")
    device_type = _must(payload, "deviceType")
    source = _must(payload, "source")

    root_id = _must(context, "rootHierarchyId")
    local_id = _must(context, "localHierarchyId")
    h_path = _must(context, "path")
    device_id = _must(context, "deviceId")
    subject_id = _must(context, "subjectId")

    if payload.get("subjectId") and payload["subjectId"] != subject_id:
        raise ValueError("payload.subjectId does not match context.subjectId")

    # --- partition controls ---
    partition_mode = controls.get("partitionMode", "byRecordTimestamp")
    forced_partition_ts = None
    if partition_mode == "datasetDate":
        forced_partition_ts = _iso_from_dataset_date(_must(controls, "datasetDate"))
    elif partition_mode == "forcePartitionTimestamp":
        forced_partition_ts = _must(controls, "forcePartitionTimestamp")

    # Wrangler dataset partitions
    partition_cols = ["root_hierarchy_id", "reading_type", "device_type", "year", "month", "day"]

    # --- generation controls ---
    gen_cfg = controls.get("generate")
    if not gen_cfg:
        raise ValueError("This version expects controls.generate (auto-generate dataset).")

    total_count = int(_must(gen_cfg, "count"))
    start_ts = _must(gen_cfg, "startTimestamp")
    step_seconds = int(gen_cfg.get("stepSeconds", 60))
    seed = gen_cfg.get("seed")

    # batching (rows are LONG rows, not original records)
    write_batch_rows = int(controls.get("writeBatchRows", 5000))
    if write_batch_rows <= 0:
        write_batch_rows = 5000

    stop_after_seconds = float(controls.get("stopAfterSeconds", 260))
    if stop_after_seconds <= 0:
        stop_after_seconds = 260

    r = _rng(seed)
    base_iso = _parse_iso(start_ts)
    if not base_iso:
        raise ValueError("generate.startTimestamp must be valid ISO timestamp")
    base_dt = dt.datetime.fromisoformat(base_iso.replace("Z", "+00:00")).astimezone(dt.timezone.utc)

    received_at = dt.datetime.now(dt.timezone.utc).isoformat().replace("+00:00", "Z")

    # --- generate + normalize streaming into batches ---
    rows_buffer: List[Dict[str, Any]] = []
    records_generated = 0
    parquet_rows_generated = 0
    batches_written = 0

    print(f"[GEN] total_count={total_count} step_seconds={step_seconds} seed={seed} writeBatchRows={write_batch_rows}")

    for i in range(total_count):
        if (time.monotonic() - start) > stop_after_seconds:
            print(
                f"[STOP] nearing timeout. generated_records={records_generated} parquet_rows={parquet_rows_generated} batches_written={batches_written}"
            )
            break

        ts = base_dt + dt.timedelta(seconds=i * step_seconds)
        ts_iso = ts.isoformat().replace("+00:00", "Z")

        rec = gen_record(reading_type, ts_iso, r, seed)
        metrics = normalize_metrics(rec.get("values") or {})
        if not metrics:
            continue

        partition_ts = forced_partition_ts or ts_iso
        year, month, day = _ymd_from_iso(partition_ts)

        meta = rec.get("metadata") or {}
        session_start = _parse_iso(meta.get("sessionStart"))
        session_end = _parse_iso(meta.get("sessionEnd"))

        for m in metrics:
            rows_buffer.append(
                {
                    "root_hierarchy_id": root_id,
                    "local_hierarchy_id": local_id,
                    "path": h_path,
                    "device_id": device_id,
                    "subject_id": subject_id,
                    "reading_type": reading_type,
                    "device_type": device_type,
                    "data_source": source,
                    "timestamp": ts_iso,
                    "session_start": session_start,
                    "session_end": session_end,
                    "received_at": received_at,
                    "metric_label": m["label"],
                    "metric_value": float(m["value"]),
                    "metric_unit": m.get("unit"),
                    "year": year,
                    "month": month,
                    "day": day,
                    "raw_record_json": _safe_json(rec),
                    "metadata_json": _safe_json(meta),
                }
            )
            parquet_rows_generated += 1

        records_generated += 1

        if records_generated == 1:
            print(f"[SAMPLE][record] {json.dumps(rec)[:1500]}")
            print(f"[SAMPLE][metrics] {json.dumps(metrics)[:1500]}")
            print(f"[SAMPLE][first_row] {json.dumps(rows_buffer[0])[:1500]}")

        if len(rows_buffer) >= write_batch_rows:
            print(f"[BATCH] preparing write batch: buffer_rows={len(rows_buffer)} records_generated={records_generated}")
            df = pd.DataFrame(rows_buffer)
            write_batch_to_s3(df, base_path, partition_cols, bucket, prefix)
            batches_written += 1
            rows_buffer = []

    if rows_buffer:
        print(f"[FLUSH] final write: buffer_rows={len(rows_buffer)} records_generated={records_generated}")
        df = pd.DataFrame(rows_buffer)
        write_batch_to_s3(df, base_path, partition_cols, bucket, prefix)
        batches_written += 1

    print(
        f"[DONE] records_generated={records_generated} parquet_rows={parquet_rows_generated} batches_written={batches_written} elapsed={time.monotonic()-start:.2f}s"
    )
    return {
        "ok": True,
        "mode": "generate",
        "s3_base_path": base_path,
        "records_generated": records_generated,
        "parquet_rows_generated": parquet_rows_generated,
        "batches_written": batches_written,
        "elapsed_seconds": round(time.monotonic() - start, 2),
    }
