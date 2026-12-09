//! Persistent video job ownership: which backend minted a job id and which client may poll it.

use super::ConfigDb;
use chrono::Utc;
use rusqlite::params;

impl ConfigDb {
    pub fn record_video_job(&self, job_id: &str, backend_id: &str, client_id: &str) {
        if let Ok(conn) = self.lock_conn() {
            let _ = conn.execute(
                "INSERT OR REPLACE INTO video_jobs (job_id, backend_id, client_id, created_at) VALUES (?1, ?2, ?3, ?4)",
                params![job_id, backend_id, client_id, Utc::now().to_rfc3339()],
            );
            let _ = conn.execute(
                "DELETE FROM video_jobs WHERE rowid <= (
                    SELECT rowid FROM video_jobs ORDER BY rowid DESC LIMIT 1 OFFSET 2000
                 )",
                [],
            );
        }
    }

    pub fn lookup_video_job(&self, job_id: &str) -> Option<(String, String)> {
        let conn = self.lock_conn().ok()?;
        conn.query_row(
            "SELECT backend_id, client_id FROM video_jobs WHERE job_id = ?1",
            params![job_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .ok()
    }

    /// Deletes video job rows created more than `days` ago. Returns the deleted row count.
    pub fn purge_video_jobs_older_than(&self, days: u64) -> usize {
        let cutoff = chrono::Duration::try_days(days.min(36_500) as i64)
            .map(|d| (Utc::now() - d).to_rfc3339())
            .unwrap_or_else(|| Utc::now().to_rfc3339());
        let Ok(conn) = self.lock_conn() else {
            return 0;
        };
        conn.execute("DELETE FROM video_jobs WHERE created_at < ?1", params![cutoff])
            .unwrap_or(0)
    }
}
