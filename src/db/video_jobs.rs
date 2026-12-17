//! Persistent video job ownership: which backend minted a job id and which client may poll it.

use super::error::DbError;
use super::ConfigDb;
use chrono::Utc;
use rusqlite::params;

impl ConfigDb {
    /// Records video job ownership. Refuses to overwrite an existing row owned by a different
    /// client so colliding upstream job IDs cannot hijack another client's job.
    pub fn record_video_job(
        &self,
        job_id: &str,
        backend_id: &str,
        client_id: &str,
    ) -> Result<(), DbError> {
        let conn = self.lock_conn()?;
        let affected = conn
            .execute(
                "INSERT INTO video_jobs (job_id, backend_id, client_id, created_at)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(job_id) DO UPDATE
                   SET backend_id = excluded.backend_id,
                       created_at = excluded.created_at
                 WHERE video_jobs.client_id = excluded.client_id",
                params![job_id, backend_id, client_id, Utc::now().to_rfc3339()],
            )
            .map_err(|e| format!("record video job: {e}"))?;
        if affected == 0 {
            return Err(DbError::Conflict(format!(
                "video job id '{job_id}' already owned by another client"
            )));
        }
        let _ = conn.execute(
            "DELETE FROM video_jobs WHERE rowid <= (
                SELECT rowid FROM video_jobs ORDER BY rowid DESC LIMIT 1 OFFSET 2000
             )",
            [],
        );
        Ok(())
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
