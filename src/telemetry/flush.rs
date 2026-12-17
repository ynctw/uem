use super::models::{
    AuditLogEntry, FlushReport, RequestLogEntry, FLUSH_BATCH, MAX_ARCHIVE_DAYS, MAX_FLUSH_ROWS,
    MIN_ARCHIVE_DAYS,
};
use super::TelemetryStore;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use rusqlite::params;
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;

impl TelemetryStore {
    pub fn flush_and_archive(&self, archive_after_days: u64) -> Result<FlushReport, String> {
        let _guard = self
            .flush_lock
            .lock()
            .map_err(|_| "flush lock poisoned".to_string())?;
        self.drain_pending_writes();

        if !self.is_logging_enabled() {
            return Err("logging is disabled".to_string());
        }
        let active = self
            .storage_paths
            .lock()
            .map_err(|_| "storage paths lock poisoned".to_string())?
            .clone()
            .ok_or_else(|| "logging storage paths are not configured".to_string())?;

        let now = Utc::now();
        let fallback_day = now.format("%Y-%m-%d").to_string();
        std::fs::create_dir_all(&active.log_dir).map_err(|e| e.to_string())?;
        std::fs::create_dir_all(&active.archive_dir).map_err(|e| e.to_string())?;

        // Keyset batches: one batch loads at most FLUSH_BATCH rows, one run moves at most
        // MAX_FLUSH_ROWS rows. Memory and run time stay flat regardless of the backlog size.
        let mut flushed_requests = 0usize;
        let mut truncated = false;
        let mut cursor: i64 = 0;
        loop {
            let reqs: Vec<RequestLogEntry> = {
                let guard = self
                    .scratch_conn
                    .lock()
                    .map_err(|_| "scratch db lock poisoned".to_string())?;
                let conn = guard
                    .as_ref()
                    .ok_or_else(|| "scratch db is not open".to_string())?;
                let mut rstmt = conn
                    .prepare(
                        "SELECT id, ts, request_id, client_name, endpoint, requested_model, backend_id, upstream_model, voice_in, voice_out, stream, status, ttft_ms, total_ms, prompt_tokens, completion_tokens, error, has_body, backend_name
                         FROM request_logs WHERE flushed = 0 AND id > ?1 ORDER BY id ASC LIMIT ?2",
                    )
                    .map_err(|e| e.to_string())?;
                let rows: Vec<RequestLogEntry> = rstmt
                    .query_map(params![cursor, FLUSH_BATCH as i64], |r| {
                        Ok(RequestLogEntry {
                            id: r.get(0)?,
                            ts: r.get(1)?,
                            request_id: r.get(2)?,
                            client_name: r.get(3)?,
                            endpoint: r.get(4)?,
                            requested_model: r.get(5)?,
                            backend_id: r.get(6)?,
                            upstream_model: r.get(7)?,
                            voice_in: r.get(8)?,
                            voice_out: r.get(9)?,
                            stream: r.get::<_, i64>(10)? != 0,
                            status: r.get::<_, i64>(11)? as u16,
                            ttft_ms: r.get::<_, Option<i64>>(12)?.map(|v| v as u64),
                            total_ms: r.get::<_, i64>(13)? as u64,
                            prompt_tokens: r.get::<_, Option<i64>>(14)?.map(|v| v as u64),
                            completion_tokens: r.get::<_, Option<i64>>(15)?.map(|v| v as u64),
                            error: r.get(16)?,
                            has_body: r.get::<_, i64>(17)? != 0,
                            backend_name: r.get(18)?,
                        })
                    })
                    .map_err(|e| e.to_string())?
                    .filter_map(Result::ok)
                    .collect();
                rows
            };
            let Some(last_id) = reqs.last().map(|r| r.id) else {
                break;
            };
            cursor = last_id;
            flushed_requests += reqs.len();

            let mut by_day: BTreeMap<String, Vec<&RequestLogEntry>> = BTreeMap::new();
            for r in &reqs {
                let day = date_bucket(&r.ts, &fallback_day);
                by_day.entry(day).or_default().push(r);
            }
            for (day, rows) in by_day {
                let p = active.log_dir.join(format!("requests-{day}.jsonl"));
                let mut f = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&p)
                    .map_err(|e| e.to_string())?;
                for r in &rows {
                    if let Ok(line) = serde_json::to_string(r) {
                        writeln!(f, "{line}").map_err(|e| e.to_string())?;
                    }
                }
                f.sync_data().map_err(|e| e.to_string())?;
                // Mark flushed only after the day file is on disk. A crash in between replays the
                // batch, so archive readers dedupe on `request_id`.
                let guard = self
                    .scratch_conn
                    .lock()
                    .map_err(|_| "scratch db lock poisoned".to_string())?;
                let conn = guard
                    .as_ref()
                    .ok_or_else(|| "scratch db is not open".to_string())?;
                let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;
                for r in &rows {
                    tx.execute(
                        "UPDATE request_logs SET flushed = 1 WHERE id = ?1",
                        params![r.id],
                    )
                    .map_err(|e| e.to_string())?;
                }
                tx.commit().map_err(|e| e.to_string())?;
            }
            if flushed_requests >= MAX_FLUSH_ROWS {
                truncated = true;
                break;
            }
        }
        let mut deleted_any = false;
        if flushed_requests > 0 {
            if let Ok(guard) = self.scratch_conn.lock() {
                if let Some(conn) = guard.as_ref() {
                if conn
                    .execute(
                        "DELETE FROM request_logs WHERE flushed = 1 AND id <= (
                            SELECT id FROM request_logs ORDER BY id DESC LIMIT 1 OFFSET 10000
                         )",
                        [],
                    )
                    .unwrap_or(0)
                    > 0
                {
                    deleted_any = true;
                }
                }
            }
        }

        let mut flushed_audits = 0usize;
        let mut cursor: i64 = 0;
        loop {
            let audits: Vec<AuditLogEntry> = {
                let guard = self
                    .scratch_conn
                    .lock()
                    .map_err(|_| "scratch db lock poisoned".to_string())?;
                let conn = guard
                    .as_ref()
                    .ok_or_else(|| "scratch db is not open".to_string())?;
                let mut astmt = conn
                    .prepare("SELECT id, ts, category, actor, message FROM audit_logs WHERE flushed = 0 AND id > ?1 ORDER BY id ASC LIMIT ?2")
                    .map_err(|e| e.to_string())?;
                let rows: Vec<AuditLogEntry> = astmt
                    .query_map(params![cursor, FLUSH_BATCH as i64], |r| {
                        Ok(AuditLogEntry {
                            id: r.get(0)?,
                            ts: r.get(1)?,
                            category: r.get(2)?,
                            actor: r.get(3)?,
                            message: r.get(4)?,
                        })
                    })
                    .map_err(|e| e.to_string())?
                    .filter_map(Result::ok)
                    .collect();
                rows
            };
            let Some(last_id) = audits.last().map(|a| a.id) else {
                break;
            };
            cursor = last_id;
            flushed_audits += audits.len();

            let mut by_day: BTreeMap<String, Vec<&AuditLogEntry>> = BTreeMap::new();
            for a in &audits {
                let day = date_bucket(&a.ts, &fallback_day);
                by_day.entry(day).or_default().push(a);
            }
            for (day, rows) in by_day {
                let p = active.log_dir.join(format!("audit-{day}.jsonl"));
                let mut f = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&p)
                    .map_err(|e| e.to_string())?;
                for a in &rows {
                    if let Ok(line) = serde_json::to_string(a) {
                        writeln!(f, "{line}").map_err(|e| e.to_string())?;
                    }
                }
                f.sync_data().map_err(|e| e.to_string())?;
                let guard = self
                    .scratch_conn
                    .lock()
                    .map_err(|_| "scratch db lock poisoned".to_string())?;
                let conn = guard
                    .as_ref()
                    .ok_or_else(|| "scratch db is not open".to_string())?;
                let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;
                for a in &rows {
                    tx.execute(
                        "UPDATE audit_logs SET flushed = 1 WHERE id = ?1",
                        params![a.id],
                    )
                    .map_err(|e| e.to_string())?;
                }
                tx.commit().map_err(|e| e.to_string())?;
            }
            if flushed_audits >= MAX_FLUSH_ROWS {
                truncated = true;
                break;
            }
        }
        if flushed_audits > 0 {
            if let Ok(guard) = self.scratch_conn.lock() {
                if let Some(conn) = guard.as_ref() {
                if conn
                    .execute(
                        "DELETE FROM audit_logs WHERE flushed = 1 AND id <= (
                            SELECT id FROM audit_logs ORDER BY id DESC LIMIT 1 OFFSET 5000
                         )",
                        [],
                    )
                    .unwrap_or(0)
                    > 0
                {
                    deleted_any = true;
                }
                }
            }
        }
        if deleted_any {
            if let Ok(guard) = self.scratch_conn.lock() {
                if let Some(conn) = guard.as_ref() {
                    let sql = if active.use_delete_journal {
                        "PRAGMA incremental_vacuum;"
                    } else {
                        "PRAGMA incremental_vacuum; PRAGMA wal_checkpoint(TRUNCATE);"
                    };
                    let _ = conn.execute_batch(sql);
                }
            }
        }

        // Atomic streaming zstd compression for .jsonl files older than archive_after_days
        let safe_days = archive_after_days.clamp(MIN_ARCHIVE_DAYS, MAX_ARCHIVE_DAYS);
        let cutoff = now
            - ChronoDuration::try_days(safe_days as i64)
                .unwrap_or_else(|| ChronoDuration::days(30));
        let mut archived_files = 0usize;
        if let Ok(entries) = std::fs::read_dir(&active.log_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.extension().and_then(|s| s.to_str()) != Some("jsonl") {
                    continue;
                }
                let Ok(meta) = entry.metadata() else { continue };
                let Ok(modified) = meta.modified() else { continue };
                let mod_dt: DateTime<Utc> = modified.into();
                if mod_dt < cutoff {
                    if let Some(fname) = path.file_name().and_then(|s| s.to_str()) {
                        let out_path = unique_archive_path(&active.archive_dir, fname, now.timestamp());
                        if compress_file_streaming_atomic(&path, &out_path).is_ok()
                            && std::fs::remove_file(&path).is_ok()
                        {
                            archived_files += 1;
                        }
                    }
                }
            }
        }

        self.last_flush_unix.store(now.timestamp(), Ordering::Relaxed);
        Ok(FlushReport {
            flushed_requests,
            flushed_audits,
            archived_files,
            flushed_at: now.to_rfc3339(),
            truncated,
        })
    }

}

fn date_bucket(ts: &str, fallback: &str) -> String {
    if ts.len() >= 10 && ts.as_bytes()[4] == b'-' && ts.as_bytes()[7] == b'-' {
        ts[..10].to_string()
    } else {
        fallback.to_string()
    }
}

pub(super) fn unique_archive_path(archive_dir: &Path, fname: &str, now_unix: i64) -> PathBuf {
    let base = archive_dir.join(format!("{fname}.zst"));
    if !base.exists() {
        return base;
    }
    let stem = fname.strip_suffix(".jsonl").unwrap_or(fname);
    let mut candidate = archive_dir.join(format!("{stem}-{now_unix}.jsonl.zst"));
    let mut n = 1u32;
    while candidate.exists() {
        candidate = archive_dir.join(format!("{stem}-{now_unix}-{n}.jsonl.zst"));
        n += 1;
    }
    candidate
}

fn compress_file_streaming_atomic(src: &Path, dst: &Path) -> std::io::Result<()> {
    let tmp = dst.with_extension("zst.tmp");
    let res = (|| -> std::io::Result<()> {
        let mut input = File::open(src)?;
        let output = File::create(&tmp)?;
        let mut encoder = zstd::stream::Encoder::new(output, 3)?;
        std::io::copy(&mut input, &mut encoder)?;
        let file = encoder.finish()?;
        file.sync_all()?;
        std::fs::rename(&tmp, dst)?;
        Ok(())
    })();
    if res.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    res
}

