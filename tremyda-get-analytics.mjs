// tremyda-get-analytics.mjs — rolling analytics summary from analytics bucket
import DuckDB from "duckdb";
import path from "node:path";
import { mkdir, rm } from "node:fs/promises";
import { createWriteStream } from "node:fs";
import { pipeline } from "node:stream/promises";

import { S3Client, ListObjectsV2Command, GetObjectCommand } from "@aws-sdk/client-s3";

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

function duckdbRun(conn, sql) {
  return new Promise((resolve, reject) => conn.run(sql, (err) => (err ? reject(err) : resolve())));
}

function duckdbAll(conn, sql) {
  return new Promise((resolve, reject) => conn.all(sql, (err, rows) => (err ? reject(err) : resolve(rows))));
}

function jsonStringifySafe(obj) {
  return JSON.stringify(obj, (_k, v) => (typeof v === "bigint" ? v.toString() : v), 2);
}

function normalizeBigInt(value) {
  if (typeof value === "bigint") return value.toString();
  if (Array.isArray(value)) return value.map(normalizeBigInt);
  if (value && typeof value === "object") {
    const out = {};
    for (const [k, v] of Object.entries(value)) out[k] = normalizeBigInt(v);
    return out;
  }
  return value;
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

async function discoverAnalyticsRootHierarchyIds(analyticsBucket, analyticsPrefix, tableName, { maxRoots = 500 } = {}) {
  const prefix = `${analyticsPrefix.replace(/^\/+|\/+$/g, "")}/${tableName}/`;
  const roots = new Set();
  let token;

  while (true) {
    const resp = await s3.send(
      new ListObjectsV2Command({
        Bucket: analyticsBucket,
        Prefix: prefix,
        ContinuationToken: token,
        MaxKeys: 1000,
      })
    );

    for (const obj of resp.Contents || []) {
      const key = obj.Key || "";
      const match = key.match(/root_hierarchy_id=([^/]+)\//);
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

// -------------------- Lambda handler --------------------
export const handler = async (event) => {
  const analytics = event.analytics || {};
  const controls = event.controls || {};

  const analyticsBucket = analytics.bucket;
  const analyticsPrefix = analytics.prefix || "daily";
  if (!analyticsBucket) throw new Error("Missing required: analytics.bucket");

  const maxRoots = Number(controls.maxRoots ?? 500);
  const tmpRoot = controls.tmpRoot || "/tmp";

  const today = toUTCDateYMD(new Date());
  const endDate = addDaysUTC(today, -1);

  const windows = [
    { name: "last_day", start: endDate, end: endDate },
    { name: "last_week", start: addDaysUTC(endDate, -6), end: endDate },
    { name: "last_year", start: addDaysUTC(endDate, -364), end: endDate },
  ];

  const tables = ["subject_rollup_daily"];

  let rootHierarchyIds = analytics.rootHierarchyIds;
  if (!Array.isArray(rootHierarchyIds) || rootHierarchyIds.length === 0) {
    rootHierarchyIds = await discoverAnalyticsRootHierarchyIds(
      analyticsBucket,
      analyticsPrefix,
      tables[0],
      { maxRoots }
    );
  }

  if (!rootHierarchyIds.length) {
    return { ok: true, windows, rootHierarchyIds: [], summaries: {} };
  }

  const dateInRange = (d, start, end) => d >= start && d <= end;
  const lastYearStart = windows[2].start;
  const lastYearEnd = windows[2].end;

  const summaries = {};

  function ensureSummary(tableName, windowName) {
    if (!summaries[tableName]) summaries[tableName] = {};
    if (!summaries[tableName][windowName]) {
      summaries[tableName][windowName] = {
        byReadingType: {},
        total: {
          subjects_count: "0",
          devices_count: "0",
          reading_events_count: "0",
          metric_rows_count: "0",
        },
      };
    }
    return summaries[tableName][windowName];
  }

  function addCounts(target, row, keys) {
    for (const k of keys) {
      const a = BigInt(target[k] || "0");
      const b = BigInt(row[k] || 0);
      target[k] = (a + b).toString();
    }
  }

  for (const rootHierarchyId of rootHierarchyIds.slice(0, maxRoots)) {
    for (const tableName of tables) {
      const basePrefix = `${analyticsPrefix.replace(/^\/+|\/+$/g, "")}/${tableName}/root_hierarchy_id=${rootHierarchyId}/`;
      const allKeys = await listAllKeys(analyticsBucket, basePrefix, { maxKeys: Infinity });

      const parquetKeys = allKeys.filter((k) => k.endsWith(".parquet") && k.includes("/date="));
      const keysInRange = [];

      for (const k of parquetKeys) {
        const m = k.match(/\/date=(\d{4}-\d{2}-\d{2})\//);
        if (!m?.[1]) continue;
        const d = m[1];
        if (dateInRange(d, lastYearStart, lastYearEnd)) keysInRange.push(k);
      }

      if (keysInRange.length === 0) {
        continue;
      }

      const localParquetDir = `${tmpRoot}/analytics_${tableName}_${rootHierarchyId}`;
      await rm(localParquetDir, { recursive: true, force: true });
      await mkdir(localParquetDir, { recursive: true });

      for (let i = 0; i < keysInRange.length; i++) {
        const k = keysInRange[i];
        const rel = k.replace(basePrefix, "");
        const localPath = path.join(localParquetDir, rel);
        await downloadS3Object(analyticsBucket, k, localPath);
      }

      const db = new DuckDB.Database(":memory:");
      const conn = db.connect();
      const glob = `${localParquetDir}/**/*.parquet`;

      try {
        await duckdbRun(conn, `SET home_directory='${sqlLit(tmpRoot)}';`);
        await duckdbRun(
          conn,
          `
          CREATE OR REPLACE VIEW analytics AS
          SELECT * FROM read_parquet('${sqlLit(glob)}', hive_partitioning=1, union_by_name=1);
          `
        );

        for (const w of windows) {
          const summary = ensureSummary(tableName, w.name);

          if (tableName === "hierarchy_rollup_daily") {
            const rows = await duckdbAll(
              conn,
              `
              SELECT
                reading_type,
                SUM(subjects_count) AS subjects_count,
                SUM(devices_count) AS devices_count,
                SUM(reading_events_count) AS reading_events_count,
                SUM(metric_rows_count) AS metric_rows_count
              FROM analytics
              WHERE date >= '${sqlLit(w.start)}' AND date <= '${sqlLit(w.end)}'
              GROUP BY 1
              ORDER BY 1;
              `
            );
            for (const row of rows) {
              const rt = String(row.reading_type ?? "unknown");
              if (!summary.byReadingType[rt]) {
                summary.byReadingType[rt] = {
                  reading_type: rt,
                  subjects_count: "0",
                  devices_count: "0",
                  reading_events_count: "0",
                  metric_rows_count: "0",
                  metrics: {},
                };
              }
              addCounts(summary.byReadingType[rt], row, [
                "subjects_count",
                "devices_count",
                "reading_events_count",
                "metric_rows_count",
              ]);
              addCounts(summary.total, row, [
                "subjects_count",
                "devices_count",
                "reading_events_count",
                "metric_rows_count",
              ]);
            }

            const metricRows = await duckdbAll(
              conn,
              `
              SELECT
                reading_type,
                metric_label,
                SUM(metric_rows_count) AS metric_rows_count
              FROM analytics
              WHERE date >= '${sqlLit(w.start)}' AND date <= '${sqlLit(w.end)}'
              GROUP BY 1,2
              ORDER BY 1,2;
              `
            );
            for (const row of metricRows) {
              const rt = String(row.reading_type ?? "unknown");
              if (!summary.byReadingType[rt]) {
                summary.byReadingType[rt] = {
                  reading_type: rt,
                  subjects_count: "0",
                  devices_count: "0",
                  reading_events_count: "0",
                  metric_rows_count: "0",
                  metrics: {},
                };
              }
              const ml = String(row.metric_label ?? "unknown");
              if (!summary.byReadingType[rt].metrics[ml]) {
                summary.byReadingType[rt].metrics[ml] = {
                  metric_label: ml,
                  metric_rows_count: "0",
                };
              }
              addCounts(summary.byReadingType[rt].metrics[ml], row, ["metric_rows_count"]);
            }
          } else {
            const rows = await duckdbAll(
              conn,
              `
              SELECT
                reading_type,
                COUNT(DISTINCT subject_id) AS subjects_count,
                COUNT(DISTINCT device_id) AS devices_count,
                SUM(reading_events_count) AS reading_events_count,
                SUM(metric_rows_count) AS metric_rows_count
              FROM analytics
              WHERE date >= '${sqlLit(w.start)}' AND date <= '${sqlLit(w.end)}'
              GROUP BY 1
              ORDER BY 1;
              `
            );
            for (const row of rows) {
              const rt = String(row.reading_type ?? "unknown");
              if (!summary.byReadingType[rt]) {
                summary.byReadingType[rt] = {
                  reading_type: rt,
                  subjects_count: "0",
                  devices_count: "0",
                  reading_events_count: "0",
                  metric_rows_count: "0",
                  metrics: {},
                };
              }
              addCounts(summary.byReadingType[rt], row, [
                "subjects_count",
                "devices_count",
                "reading_events_count",
                "metric_rows_count",
              ]);
              addCounts(summary.total, row, [
                "subjects_count",
                "devices_count",
                "reading_events_count",
                "metric_rows_count",
              ]);
            }

            const metricRows = await duckdbAll(
              conn,
              `
              SELECT
                reading_type,
                metric_label,
                SUM(metric_rows_count) AS metric_rows_count
              FROM analytics
              WHERE date >= '${sqlLit(w.start)}' AND date <= '${sqlLit(w.end)}'
              GROUP BY 1,2
              ORDER BY 1,2;
              `
            );
            for (const row of metricRows) {
              const rt = String(row.reading_type ?? "unknown");
              if (!summary.byReadingType[rt]) {
                summary.byReadingType[rt] = {
                  reading_type: rt,
                  subjects_count: "0",
                  devices_count: "0",
                  reading_events_count: "0",
                  metric_rows_count: "0",
                  metrics: {},
                };
              }
              const ml = String(row.metric_label ?? "unknown");
              if (!summary.byReadingType[rt].metrics[ml]) {
                summary.byReadingType[rt].metrics[ml] = {
                  metric_label: ml,
                  metric_rows_count: "0",
                };
              }
              addCounts(summary.byReadingType[rt].metrics[ml], row, ["metric_rows_count"]);
            }
          }
        }
      } finally {
        await new Promise((r) => conn.close(r));
        await new Promise((r) => db.close(r));
      }
    }
  }

  const summariesSafe = normalizeBigInt(summaries);
  console.log(jsonStringifySafe(summariesSafe));
  return { ok: true, windows, rootHierarchyIds, summaries: summariesSafe };
};
