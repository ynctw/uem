use super::models::{AuditLogEntry, BodyCapture, RequestLogEntry};
use super::TelemetryStore;
use chrono::Utc;
use rusqlite::{params, Connection};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

static LAST_WRITE_ERROR_SEC: AtomicI64 = AtomicI64::new(0);

impl TelemetryStore {
    pub fn list_recent_requests(&self, limit: usize, client: Option<&str>) -> Vec<RequestLogEntry> {
        self.drain_pending_writes();
        let Ok(guard) = self.scratch_conn.lock() else {
            return vec![];
        };
        let Some(conn) = guard.as_ref() else {
            return vec![];
        };
        let sql = if client.is_some() {
            "SELECT id, ts, request_id, client_name, endpoint, requested_model, backend_id, upstream_model, voice_in, voice_out, stream, status, ttft_ms, total_ms, prompt_tokens, completion_tokens, error, has_body, backend_name
             FROM request_logs WHERE client_name = ?1 ORDER BY id DESC LIMIT ?2"
        } else {
            "SELECT id, ts, request_id, client_name, endpoint, requested_model, backend_id, upstream_model, voice_in, voice_out, stream, status, ttft_ms, total_ms, prompt_tokens, completion_tokens, error, has_body, backend_name
             FROM request_logs ORDER BY id DESC LIMIT ?1"
        };
        let Ok(mut stmt) = conn.prepare(sql) else {
            return vec![];
        };
        let map_row = |r: &rusqlite::Row<'_>| -> rusqlite::Result<RequestLogEntry> {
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
        };
        if let Some(c) = client {
            stmt.query_map(params![c, limit as i64], map_row)
                .map(|rows| rows.filter_map(Result::ok).collect())
                .unwrap_or_default()
        } else {
            stmt.query_map(params![limit as i64], map_row)
                .map(|rows| rows.filter_map(Result::ok).collect())
                .unwrap_or_default()
        }
    }

    pub fn get_body_capture(&self, request_id: &str) -> Option<BodyCapture> {
        self.drain_pending_writes();
        let guard = self.scratch_conn.lock().ok()?;
        let conn = guard.as_ref()?;
        conn.query_row(
            "SELECT request_id, ts, client_name, endpoint, requested_model, upstream_model, raw_request, rewritten_request, raw_response, status, ttft_ms, total_ms
             FROM body_captures WHERE request_id = ?1",
            params![request_id],
            |r| {
                Ok(BodyCapture {
                    request_id: r.get(0)?,
                    ts: r.get(1)?,
                    client_name: r.get(2)?,
                    endpoint: r.get(3)?,
                    requested_model: r.get(4)?,
                    upstream_model: r.get(5)?,
                    raw_request: r.get(6)?,
                    rewritten_request: r.get(7)?,
                    raw_response: r.get(8)?,
                    status: r.get::<_, i64>(9)? as u16,
                    ttft_ms: r.get::<_, Option<i64>>(10)?.map(|v| v as u64),
                    total_ms: r.get::<_, i64>(11)? as u64,
                })
            },
        )
        .ok()
    }

    pub fn list_recent_audits(&self, limit: usize) -> Vec<AuditLogEntry> {
        self.drain_pending_writes();
        let Ok(guard) = self.scratch_conn.lock() else {
            return vec![];
        };
        let Some(conn) = guard.as_ref() else {
            return vec![];
        };
        let Ok(mut stmt) = conn.prepare(
            "SELECT id, ts, category, actor, message FROM audit_logs ORDER BY id DESC LIMIT ?1",
        ) else {
            return vec![];
        };
        stmt.query_map(params![limit as i64], |r| {
            Ok(AuditLogEntry {
                id: r.get(0)?,
                ts: r.get(1)?,
                category: r.get(2)?,
                actor: r.get(3)?,
                message: r.get(4)?,
            })
        })
        .map(|rows| rows.filter_map(Result::ok).collect())
        .unwrap_or_default()
    }

}

pub(super) fn note_write_failure(counter: &AtomicU64, what: &str, err: &str) {
    counter.fetch_add(1, Ordering::Relaxed);
    let now = Utc::now().timestamp();
    let last = LAST_WRITE_ERROR_SEC.load(Ordering::Relaxed);
    if now.saturating_sub(last) >= 60
        && LAST_WRITE_ERROR_SEC
            .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    {
        tracing::error!("{what} failed: {err}");
    }
}

/// Deletes every captured body with `id <= cutoff`, marks those request rows body-less, and
/// returns the freed byte count so the caller can update `body_bytes` after `tx.commit()`.
fn free_bodies_upto(conn: &Connection, cutoff: i64) -> Result<i64, String> {
    let freed = conn
        .query_row(
            "SELECT IFNULL(SUM(bytes), 0) FROM body_captures WHERE id <= ?1",
            params![cutoff],
            |r| r.get::<_, i64>(0),
        )
        .unwrap_or(0);
    if let Err(e) = conn.execute(
        "UPDATE request_logs SET has_body = 0 WHERE request_id IN (
            SELECT request_id FROM body_captures WHERE id <= ?1
         )",
        params![cutoff],
    ) {
        return Err(format!("mark evicted bodies: {e}"));
    }
    if let Err(e) = conn.execute("DELETE FROM body_captures WHERE id <= ?1", params![cutoff]) {
        return Err(format!("delete evicted bodies: {e}"));
    }
    Ok(freed.max(0))
}

/// Deletes the smallest prefix of the oldest captured bodies that brings the byte budget back into
/// range. At most 256 rows are inspected per call. Returns `Ok(None)` when nothing is left to delete.
fn evict_oldest_bodies(
    conn: &Connection,
    held: i64,
    max_body_bytes: i64,
) -> Result<Option<i64>, String> {
    let rows: Vec<(i64, i64)> = {
        let mut stmt = match conn.prepare("SELECT id, bytes FROM body_captures ORDER BY id ASC LIMIT 256")
        {
            Ok(s) => s,
            Err(e) => return Err(format!("select oldest bodies: {e}")),
        };
        let fetched = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)));
        let rows: Vec<(i64, i64)> = match fetched {
            Ok(rows) => rows.filter_map(Result::ok).collect(),
            Err(e) => return Err(format!("read oldest bodies: {e}")),
        };
        rows
    };
    let mut freed = 0i64;
    let mut cutoff = 0i64;
    for (id, bytes) in rows {
        freed += bytes.max(0);
        cutoff = id;
        if held - freed <= max_body_bytes {
            break;
        }
    }
    if cutoff <= 0 {
        return Ok(None);
    }
    let deleted = free_bodies_upto(conn, cutoff)?;
    Ok(Some(deleted))
}

/// Writes one request row and its captured body, if any, in one transaction. Enforces both scratch
/// budgets: the number of stored bodies and their total bytes. Returns the database error text so
/// the caller can count the failure instead of dropping it.
pub(super) fn write_request_row(
    conn: &Connection,
    entry: &RequestLogEntry,
    body: Option<&BodyCapture>,
    max_bodies: i64,
    max_body_bytes: i64,
    body_bytes: &AtomicI64,
) -> Result<(), String> {
    let Ok(tx) = conn.unchecked_transaction() else {
        return Err("could not begin scratch transaction".to_string());
    };
    if let Err(e) = tx.execute(
        "INSERT OR REPLACE INTO request_logs
         (ts, request_id, client_name, endpoint, requested_model, backend_id, backend_name, upstream_model, voice_in, voice_out, stream, status, ttft_ms, total_ms, prompt_tokens, completion_tokens, error, has_body, flushed)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, 0)",
        params![
            entry.ts,
            entry.request_id,
            entry.client_name,
            entry.endpoint,
            entry.requested_model,
            entry.backend_id,
            entry.backend_name,
            entry.upstream_model,
            entry.voice_in,
            entry.voice_out,
            entry.stream as i64,
            entry.status as i64,
            entry.ttft_ms.map(|v| v as i64),
            entry.total_ms as i64,
            entry.prompt_tokens.map(|v| v as i64),
            entry.completion_tokens.map(|v| v as i64),
            entry.error,
            body.is_some() as i64,
        ],
    ) {
        return Err(format!("insert request_logs: {e}"));
    }

    let mut evicted = false;
    let mut pending_delta: i64 = 0;
    if let Some(b) = body {
        let row_bytes = (b.raw_request.len() + b.rewritten_request.len() + b.raw_response.len())
            as i64;
        // A repeated write for the same `request_id` replaces the old row. Remove its bytes first
        // so the budget does not drift upward.
        let prior = tx
            .query_row(
                "SELECT bytes FROM body_captures WHERE request_id = ?1",
                params![b.request_id],
                |r| r.get::<_, i64>(0),
            )
            .unwrap_or(0);
        if let Err(e) = tx.execute(
            "INSERT OR REPLACE INTO body_captures
             (request_id, ts, client_name, endpoint, requested_model, upstream_model, raw_request, rewritten_request, raw_response, status, ttft_ms, total_ms, bytes)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
            params![
                b.request_id,
                b.ts,
                b.client_name,
                b.endpoint,
                b.requested_model,
                b.upstream_model,
                b.raw_request,
                b.rewritten_request,
                b.raw_response,
                b.status as i64,
                b.ttft_ms.map(|v| v as i64),
                b.total_ms as i64,
                row_bytes,
            ],
        ) {
            return Err(format!("insert body_captures: {e}"));
        }
        pending_delta += row_bytes - prior;

        // Count eviction: keep the newest `max_bodies` rows. Indexed O(log N) cutoff.
        if let Ok(cutoff_id) = tx.query_row(
            "SELECT id FROM body_captures ORDER BY id DESC LIMIT 1 OFFSET ?1",
            params![max_bodies],
            |r| r.get::<_, i64>(0),
        ) {
            pending_delta -= free_bodies_upto(&tx, cutoff_id)?;
            evicted = true;
        }
        // Byte eviction: drop the oldest bodies until the byte budget holds. The round cap keeps
        // one write from blocking the writer thread for long after a restart at a high budget.
        let mut rounds = 0;
        while body_bytes.load(Ordering::Relaxed) + pending_delta > max_body_bytes && rounds < 64 {
            rounds += 1;
            let held = body_bytes.load(Ordering::Relaxed) + pending_delta;
            match evict_oldest_bodies(&tx, held, max_body_bytes)? {
                Some(freed) => {
                    pending_delta -= freed;
                    evicted = true;
                }
                None => break,
            }
        }
    }

    if let Err(e) = tx.commit() {
        return Err(format!("commit scratch write: {e}"));
    }
    if pending_delta != 0 {
        body_bytes.fetch_add(pending_delta, Ordering::Relaxed);
    }
    if evicted {
        // Return freed pages to the operating system. Not valid inside a transaction.
        let _ = conn.execute_batch("PRAGMA incremental_vacuum;");
    }
    Ok(())
}

