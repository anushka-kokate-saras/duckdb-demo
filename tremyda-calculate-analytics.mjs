import DuckDB from "duckdb";
import path from "node:path";
import { mkdir, rm, stat } from "node:fs/promises";
import { createWriteStream, createReadStream } from "node:fs";
import { pipeline } from "node:stream/promises";

import {
  S3Client,
  ListObjectsV2Command,
  GetObjectCommand,
  PutObjectCommand,
  DeleteObjectsCommand,
} from "@aws-sdk/client-s3";

const s3 = new S3Client({});

// -------------------- small helpers --------------------
function sqlLit(s) {
  return String(s).replace(/'/g, "''");
}

function parseYMD(ymd) {
  const [y, m, d] = String(ymd).split("-").map((x) => x.trim());
  if (!y || !m || !d) throw new Error(`Invalid date (YYYY-MM-DD): ${ymd}`);
  const mm = m.padStart(2, "0");
  const dd = d.padStart(2, "0");
  return { year: y, month: mm, day: dd, ymd: `${y}-${mm}-${dd}` };
}

function toUTCDateYMD(dateObj) {
  const y = dateObj.getUTCFullYear();
  const m = String(dateObj.getUTCMonth() + 1).padStart(2, "0");
  const d = String(dateObj.getUTCDate()).padStart(2, "0");
  return `${y}-${m}-${d}`;
}

function addDaysUTC(ymd, days) {
  const { year, month, day } = parseYMD(ymd);
  const dt = new Date(Date.UTC(Number(year), Number(month) - 1, Number(day)));
  dt.setUTCDate(dt.getUTCDate() + days);
  return toUTCDateYMD(dt);
}

function listDatesInRange(startYmd, endYmd) {
  const dates = [];
  let cur = startYmd;
  while (cur <= endYmd) {
    dates.push(cur);
    cur = addDaysUTC(cur, 1);
  }
  return dates;
}

function resolveWindow(windowCfg = {}) {
  const mode = (windowCfg.mode || "rolling").toLowerCase();

  if (mode === "single") {
    if (!windowCfg.datasetDate) throw new Error("window.mode=single requires window.datasetDate");
    return [parseYMD(windowCfg.datasetDate).ymd];
  }

  if (mode === "range") {
    if (!windowCfg.startDate || !windowCfg.endDate)
      throw new Error("window.mode=range requires window.startDate and window.endDate");
    const s = parseYMD(windowCfg.startDate).ymd;
    const e = parseYMD(windowCfg.endDate).ymd;
    if (s > e) throw new Error("window.startDate must be <= window.endDate");
    return listDatesInRange(s, e);
  }

  const daysBack = Number(windowCfg.daysBack ?? 1);
  if (Number.isNaN(daysBack) || daysBack < 0) throw new Error("window.daysBack must be >= 0");
  const today = toUTCDateYMD(new Date());
  const dates = [];
  for (let i = 0; i <= daysBack; i++) dates.push(addDaysUTC(today, -i));
  return dates;
}

// -------------------- S3 helpers --------------------
async function listAllKeys(bucket, prefix, { maxKeys = Infinity } = {}) {
  const keys = [];
  let token;
  while (true) {
    const resp = await s3.send(
      new ListObjectsV2Command({
        Bucket: bucket,
        Prefix: prefix,
        ContinuationToken: token,
        MaxKeys: 1000,
      })
    );
    for (const obj of resp.Contents || []) {
      if (obj.Key) {
        keys.push(obj.Key);
        if (keys.length >= maxKeys) return keys;
      }
    }
    if (!resp.IsTruncated) break;
    token = resp.NextContinuationToken;
  }
  return keys;
}

async function discoverRootHierarchyIds(rawBucket, rawPrefix, { maxRoots = 500 } = {}) {
  // Discover roots from: <rawPrefix>/root_hierarchy_id=<root>/
  const prefix = `${rawPrefix.replace(/^\/+|\/+$/g, "")}/`;
  const roots = new Set();
  let token;

  while (true) {
    const resp = await s3.send(
      new ListObjectsV2Command({
        Bucket: rawBucket,
        Prefix: prefix,
        Delimiter: "/",
        ContinuationToken: token,
        MaxKeys: 1000,
      })
    );

    for (const cp of resp.CommonPrefixes || []) {
      const p = cp.Prefix || "";
      const match = p.match(/root_hierarchy_id=([^/]+)\//);
      if (match?.[1]) roots.add(match[1]);
      if (roots.size >= maxRoots) break;
    }

    if (roots.size >= maxRoots) break;
    if (!resp.IsTruncated) break;
    token = resp.NextContinuationToken;
  }

  return Array.from(roots);
}

async function downloadS3Object(bucket, key, localPath) {
  const resp = await s3.send(new GetObjectCommand({ Bucket: bucket, Key: key }));
  await mkdir(path.dirname(localPath), { recursive: true });
  await pipeline(resp.Body, createWriteStream(localPath));
}

async function uploadFileToS3(localPath, bucket, key) {
  await s3.send(
    new PutObjectCommand({
      Bucket: bucket,
      Key: key,
      Body: createReadStream(localPath),
      ContentType: "application/octet-stream",
    })
  );
}

async function deletePrefix(bucket, prefix) {
  let token;
  while (true) {
    const resp = await s3.send(
      new ListObjectsV2Command({
        Bucket: bucket,
        Prefix: prefix,
        ContinuationToken: token,
        MaxKeys: 1000,
      })
    );

    const contents = resp.Contents || [];
    if (contents.length > 0) {
      for (let i = 0; i < contents.length; i += 1000) {
        const chunk = contents.slice(i, i + 1000);
        await s3.send(
          new DeleteObjectsCommand({
            Bucket: bucket,
            Delete: { Objects: chunk.map((o) => ({ Key: o.Key })) },
          })
        );
      }
    }

    if (!resp.IsTruncated) break;
    token = resp.NextContinuationToken;
  }
}

// -------------------- DuckDB wrappers --------------------
function duckdbRun(conn, sql) {
  return new Promise((resolve, reject) => conn.run(sql, (err) => (err ? reject(err) : resolve())));
}
function duckdbAll(conn, sql) {
  return new Promise((resolve, reject) => conn.all(sql, (err, rows) => (err ? reject(err) : resolve(rows))));
}

// -------------------- schema mapping --------------------
function pickColumn(colsSet, candidates) {
  for (const c of candidates) if (colsSet.has(c)) return c;
  return null;
}

/**
 * Root may not be stored as a parquet column (partition-only or absent).
 * In your data, we can derive it from path like: "l1<uuid>/l3/..."
 */
function buildSchemaMapping(cols) {
  const set = new Set(cols);

  const pathCol = pickColumn(set, ["path", "hierarchy_path", "hierarchyPath"]);

  // If root column exists, use it. Otherwise derive from path.
  const rootCol = pickColumn(set, [
    "root_hierarchy_id",
    "rootHierarchyId",
    "hierarchy_id",
    "hierarchyId",
    "root_id",
  ]);

  let rootExpr = null;
  if (rootCol) {
    rootExpr = rootCol;
  } else if (pathCol) {
    // Extract UUID after 'l1' prefix in your path.
    // Example: l1f14f79f5-4282-408c-b90c-9eb1adb783f5/l3
    rootExpr = `regexp_extract(${pathCol}, 'l1([0-9a-fA-F-]{36})', 1)`;
  }

  const mapping = {
    rootExpr, // expression, never use mapping.root
    path: pathCol,
    subject: pickColumn(set, ["subject_id", "subjectId"]),
    device: pickColumn(set, ["device_id", "deviceId"]),
    readingType: pickColumn(set, ["reading_type", "readingType"]),
    deviceType: pickColumn(set, ["device_type", "deviceType"]),
    timestamp: pickColumn(set, ["timestamp", "ts", "time", "reading_timestamp", "readingTimestamp"]),
    metricLabel: pickColumn(set, ["metric_label", "metricLabel", "label"]),
    metricValue: pickColumn(set, ["metric_value", "metricValue", "value"]),
  };

  const required = ["rootExpr", "path", "subject", "device", "readingType", "deviceType", "timestamp", "metricLabel", "metricValue"];
  const missing = required.filter((k) => !mapping[k]);

  return { mapping, missing };
}

// -------------------- core rollup (one root, one day) --------------------
async function computeOneDay({
  rawBucket,
  rawPrefix,
  rootHierarchyId,
  analyticsBucket,
  analyticsPrefix,
  datasetDate,
  overwrite = true,
  maxFilesToDownload = 200000,
  tmpRoot = "/tmp",
}) {
  const { year, month, day, ymd } = parseYMD(datasetDate);

  const rawBasePrefix = `${rawPrefix.replace(/^\/+|\/+$/g, "")}/root_hierarchy_id=${rootHierarchyId}/`;
  const dayNeedle = `/year=${year}/month=${month}/day=${day}/`;

  console.log("--------------------------------------------------");
  console.log("[DAY]", { rootHierarchyId, datasetDate: ymd, rawBasePrefix, dayNeedle });

  const allKeys = await listAllKeys(rawBucket, rawBasePrefix, { maxKeys: maxFilesToDownload });
  const parquetKeys = allKeys.filter((k) => k.endsWith(".parquet") && k.includes(dayNeedle));

  console.log("[S3]", { rootHierarchyId, allKeys: allKeys.length, parquetKeys: parquetKeys.length });

  if (parquetKeys.length === 0) {
    console.log("[SKIP] No parquet files for this day/root.");
    return { ok: true, rootHierarchyId, date: ymd, filesDownloaded: 0, outputs: [] };
  }

  const localParquetDir = `${tmpRoot}/parquet_${rootHierarchyId}_${ymd}`;
  const localOutDir = `${tmpRoot}/out_${rootHierarchyId}_${ymd}`;

  await rm(localParquetDir, { recursive: true, force: true });
  await rm(localOutDir, { recursive: true, force: true });
  await mkdir(localParquetDir, { recursive: true });
  await mkdir(localOutDir, { recursive: true });

  for (let i = 0; i < parquetKeys.length; i++) {
    const k = parquetKeys[i];
    const rel = k.replace(rawBasePrefix, "");
    const localPath = path.join(localParquetDir, rel);
    if (i % 50 === 0) console.log(`[DL][${rootHierarchyId}] ${i}/${parquetKeys.length}`);
    await downloadS3Object(rawBucket, k, localPath);
  }
  console.log(`[DL][${rootHierarchyId}] done. localParquetDir=${localParquetDir}`);

  // DuckDB
  const db = new DuckDB.Database(":memory:");
  const conn = db.connect();

  // IMPORTANT: include hive_partitioning + union_by_name so partition columns appear in schema
  const glob = `${localParquetDir}/**/*.parquet`;
  const parquetFn = `read_parquet('${sqlLit(glob)}', hive_partitioning=1, union_by_name=1)`;

  try {
    await duckdbRun(conn, `SET home_directory='${sqlLit(tmpRoot)}';`);
    console.log(`[DUCKDB][${rootHierarchyId}] parquetFn=${parquetFn}`);

    // 1) Detect schema (INCLUDING partition columns)
    const schemaRows = await duckdbAll(conn, `DESCRIBE SELECT * FROM ${parquetFn} LIMIT 1;`);
    const colNames = schemaRows.map((r) => r.column_name);

    console.log("========== RAW PARQUET SCHEMA (DuckDB sees) ==========");
    console.log(JSON.stringify(colNames, null, 2));

    const { mapping, missing } = buildSchemaMapping(colNames);

    console.log("========== COLUMN MAPPING ==========");
    console.log(JSON.stringify(mapping, null, 2));

    console.log("[MAPPING] rootExpr =", mapping.rootExpr);
    if (!mapping.rootExpr) {
      throw new Error(
        `rootExpr could not be derived. Ensure either a root column exists or path matches pattern l1<uuid>/. Path col: ${mapping.path}`
      );
    }

    if (missing.length) {
      console.log("========== MISSING REQUIRED COLUMNS ==========");
      console.log(JSON.stringify(missing, null, 2));
      throw new Error(
        `Parquet schema missing required columns: ${missing.join(", ")}. Columns present: ${colNames.join(", ")}`
      );
    }

    // 2) Canonical readings view
    await duckdbRun(
      conn,
      `
      CREATE OR REPLACE VIEW readings AS
      SELECT
        ${mapping.rootExpr}    AS root_hierarchy_id,
        ${mapping.path}        AS path,
        ${mapping.subject}     AS subject_id,
        ${mapping.device}      AS device_id,
        ${mapping.readingType} AS reading_type,
        ${mapping.deviceType}  AS device_type,
        CAST(${mapping.timestamp} AS TIMESTAMP) AS ts,
        ${mapping.metricLabel} AS metric_label,
        CAST(${mapping.metricValue} AS DOUBLE)  AS metric_value
      FROM ${parquetFn};
      `
    );

    const cntReadings = await duckdbAll(conn, `SELECT COUNT(*) AS n FROM readings;`);
    console.log(`[COUNT][readings] rows=${cntReadings[0].n}`);

    // 3) reading_events (avoid double-count from LONG metrics)
    await duckdbRun(
      conn,
      `
      CREATE OR REPLACE VIEW reading_events AS
      SELECT
        root_hierarchy_id,
        path,
        subject_id,
        device_id,
        reading_type,
        device_type,
        metric_label,
        ts,
        (subject_id || '|' || device_id || '|' || reading_type || '|' || CAST(ts AS VARCHAR)) AS reading_event_id
      FROM readings
      GROUP BY 1,2,3,4,5,6,7,8,9;
      `
    );

    const cntEvents = await duckdbAll(conn, `SELECT COUNT(*) AS n FROM reading_events;`);
    console.log(`[COUNT][reading_events] rows=${cntEvents[0].n}`);

    // 4) Leaf-only nodes (no path expansion)
    await duckdbRun(
      conn,
      `
      CREATE OR REPLACE VIEW expanded_nodes AS
      SELECT
        root_hierarchy_id,
        subject_id,
        device_id,
        device_type,
        reading_type,
        metric_label,
        ts,
        reading_event_id,
        path AS node_path
      FROM reading_events;
      `
    );

    const cntExpanded = await duckdbAll(conn, `SELECT COUNT(*) AS n FROM expanded_nodes;`);
    console.log(`[COUNT][expanded_nodes] rows=${cntExpanded[0].n}`);

    // 5) Metric rows at leaf-only path
    await duckdbRun(
      conn,
      `
      CREATE OR REPLACE VIEW expanded_metric_rows AS
      SELECT
        root_hierarchy_id,
        subject_id,
        device_id,
        device_type,
        reading_type,
        metric_label,
        metric_value,
        ts,
        path AS node_path
      FROM readings;
      `
    );

    // 6) Subject-level rollup
    await duckdbRun(
      conn,
      `
      CREATE OR REPLACE TABLE subject_rollup_daily AS
      SELECT
        root_hierarchy_id,
        node_path,
        '${sqlLit(ymd)}' AS date,
        subject_id,
        device_id,
        reading_type,
        device_type,
        metric_label,
        COUNT(DISTINCT reading_event_id) AS reading_events_count,
        MIN(ts) AS min_ts,
        MAX(ts) AS max_ts
      FROM expanded_nodes
      GROUP BY 1,2,3,4,5,6,7,8;
      `
    );

    await duckdbRun(
      conn,
      `
      CREATE OR REPLACE TABLE subject_rollup_daily_final AS
      SELECT
        s.*,
        COALESCE(m.metric_rows_count, 0) AS metric_rows_count,
        m.metric_min_value,
        m.metric_max_value
      FROM subject_rollup_daily s
      LEFT JOIN (
        SELECT
          root_hierarchy_id,
          node_path,
          '${sqlLit(ymd)}' AS date,
          subject_id,
          device_id,
          reading_type,
          device_type,
          metric_label,
          COUNT(*) AS metric_rows_count,
          MIN(metric_value) AS metric_min_value,
          MAX(metric_value) AS metric_max_value
        FROM expanded_metric_rows
        GROUP BY 1,2,3,4,5,6,7,8
      ) m
      USING (root_hierarchy_id, node_path, date, subject_id, device_id, reading_type, device_type, metric_label);
      `
    );

    const srRows = await duckdbAll(conn, `SELECT COUNT(*) AS n FROM subject_rollup_daily_final;`);
    console.log(`[COUNT][subject_rollup_daily_final] rows=${srRows[0].n}`);

    // Export Parquet locally
    const localSubjectOut = path.join(localOutDir, "subject_rollup_daily.parquet");

    await duckdbRun(conn, `COPY (SELECT * FROM subject_rollup_daily_final) TO '${sqlLit(localSubjectOut)}' (FORMAT PARQUET);`);

    const f2 = await stat(localSubjectOut);
    console.log(`[FILE] subject_rollup_daily.parquet bytes=${f2.size} path=${localSubjectOut}`);

    // Upload to analytics bucket
    const aPrefix = analyticsPrefix.replace(/^\/+|\/+$/g, "");
    const outDayPrefix2 = `${aPrefix}/subject_rollup_daily/root_hierarchy_id=${rootHierarchyId}/date=${ymd}/`;

    if (overwrite) {
      console.log(`[S3][${rootHierarchyId}] overwrite=true deleting:`, outDayPrefix2);
      await deletePrefix(analyticsBucket, outDayPrefix2);
    }

    const outKey2 = `${outDayPrefix2}part-000.parquet`;

    console.log(`[UPLOAD] -> s3://${analyticsBucket}/${outKey2}`);

    await uploadFileToS3(localSubjectOut, analyticsBucket, outKey2);

    console.log("[DONE][DAY] uploaded outputs.");

    return {
      ok: true,
      rootHierarchyId,
      date: ymd,
      filesDownloaded: parquetKeys.length,
      outputs: [`s3://${analyticsBucket}/${outKey2}`],
    };
  } finally {
    await new Promise((r) => conn.close(r));
    await new Promise((r) => db.close(r));
  }
}

// -------------------- Lambda handler --------------------
export const handler = async (event) => {
  const raw = event.raw || {};
  const analytics = event.analytics || {};
  const windowCfg = event.window || {};
  const controls = event.controls || {};

  const rawBucket = raw.bucket;
  const rawPrefix = raw.prefix || "raw";

  const analyticsBucket = analytics.bucket;
  const analyticsPrefix = analytics.prefix || "daily";

  if (!rawBucket) throw new Error("Missing required: raw.bucket");
  if (!analyticsBucket) throw new Error("Missing required: analytics.bucket");

  const dates = resolveWindow(windowCfg);
  console.log("[RUN] dates:", dates);

  const maxRoots = Number(controls.maxRoots ?? 500);
  const overwrite = Boolean(controls.overwrite ?? true);
  const maxFilesToDownload = Number(controls.maxFilesToDownload ?? 200000);

  let rootHierarchyIds = raw.rootHierarchyIds;
  if (!Array.isArray(rootHierarchyIds) || rootHierarchyIds.length === 0) {
    console.log("[ROOTS] discovering from S3...");
    rootHierarchyIds = await discoverRootHierarchyIds(rawBucket, rawPrefix, { maxRoots });
  }

  if (!rootHierarchyIds.length) {
    console.log("[ROOTS] none found");
    return { ok: true, dates, rootHierarchyIds: [], results: [] };
  }

  console.log("[ROOTS] will process:", rootHierarchyIds);

  const results = [];
  for (const rootHierarchyId of rootHierarchyIds.slice(0, maxRoots)) {
    for (const d of dates) {
      results.push(
        await computeOneDay({
          rawBucket,
          rawPrefix,
          rootHierarchyId,
          analyticsBucket,
          analyticsPrefix,
          datasetDate: d,
          overwrite,
          maxFilesToDownload,
        })
      );
    }
  }

  return { ok: true, dates, rootHierarchyIds, results };
};
