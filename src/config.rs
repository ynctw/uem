use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeConfig {
    pub listen_addr: String,
    pub data_dir: PathBuf,
    pub modules_dir: PathBuf,
    pub scratch_dir: PathBuf,
    pub log_dir: PathBuf,
    pub archive_dir: PathBuf,
    /// Raw `UEM_SMB_MOUNT_MAP` mapping string (`\host\share=/mnt/smb/share;...`).
    pub smb_mount_map_raw: String,
    /// Test-only bypass allowing local directories for Scratch/Log probes when no SMB mount exists.
    pub allow_local_storage_for_tests: bool,
    pub flush_interval_minutes: u64,
    pub archive_after_days: u64,
    pub scratch_max_bodies: usize,
    /// Byte budget for captured bodies held in `/scratch`. Keeps a full tmpfs from silently
    /// rejecting writes.
    pub scratch_max_body_bytes: usize,
    /// Total timeout for one non-streaming upstream call. `0` disables it.
    pub upstream_nonstream_timeout_secs: u64,
    /// Socket read timeout for the shared upstream client. `0` disables it.
    pub upstream_read_timeout_secs: u64,
    /// Maximum concurrent streaming pumps.
    pub max_inflight_streams: usize,
    /// Login attempts accepted per source address and username in one 60-second window.
    pub login_rate_per_min: usize,
    /// File that holds generated bootstrap credentials.
    pub bootstrap_secrets_file: PathBuf,
    /// Also print generated bootstrap credentials to the log.
    pub bootstrap_log_secrets: bool,
    pub poll_interval_seconds: u64,
    pub tls_cert_file: Option<PathBuf>,
    pub tls_key_file: Option<PathBuf>,
    pub custom_ca_bundle: Option<PathBuf>,
    pub admin_username: String,
    #[serde(skip_serializing)]
    pub admin_password: Option<String>,
    #[serde(skip_serializing)]
    pub metrics_bearer_token: Option<String>,
    pub allow_unauthenticated_default: bool,
}

impl RuntimeConfig {
    pub fn from_env() -> Self {
        let env_str = |k: &str| std::env::var(k).ok().filter(|v| !v.trim().is_empty());
        let env_path = |k: &str, def: &str| {
            env_str(k)
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from(def))
        };
        let env_u64 = |k: &str, def: u64| {
            env_str(k)
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(def)
        };
        let env_bool = |k: &str| {
            env_str(k)
                .map(|v| matches!(v.to_lowercase().as_str(), "1" | "true" | "yes"))
                .unwrap_or(false)
        };

        Self {
            listen_addr: env_str("UEM_LISTEN_ADDR").unwrap_or_else(|| "0.0.0.0:8090".to_string()),
            data_dir: env_path("UEM_DATA_DIR", "/data"),
            modules_dir: env_path("UEM_MODULES_DIR", "/data/modules"),
            scratch_dir: env_path("UEM_SCRATCH_DIR", "/scratch"),
            log_dir: env_path("UEM_LOG_DIR", "/logs"),
            archive_dir: env_path("UEM_ARCHIVE_DIR", "/archive"),
            smb_mount_map_raw: env_str("UEM_SMB_MOUNT_MAP").unwrap_or_default(),
            allow_local_storage_for_tests: env_bool("UEM_ALLOW_LOCAL_STORAGE_FOR_TESTS"),
            flush_interval_minutes: env_u64("UEM_FLUSH_INTERVAL_MINUTES", 720),
            archive_after_days: env_u64("UEM_ARCHIVE_AFTER_DAYS", 30),
            scratch_max_bodies: env_u64("UEM_SCRATCH_MAX_BODIES", 2000) as usize,
            scratch_max_body_bytes: (env_u64("UEM_SCRATCH_MAX_BODY_MB", 256).clamp(1, 4096)
                * 1024
                * 1024) as usize,
            upstream_nonstream_timeout_secs: env_u64("UEM_UPSTREAM_NONSTREAM_TIMEOUT_SECS", 600)
                .clamp(0, 86_400),
            upstream_read_timeout_secs: env_u64("UEM_UPSTREAM_READ_TIMEOUT_SECS", 0)
                .clamp(0, 86_400),
            max_inflight_streams: env_u64("UEM_MAX_INFLIGHT_STREAMS", 256).clamp(1, 100_000)
                as usize,
            login_rate_per_min: env_u64("UEM_LOGIN_RATE_PER_MIN", 10).clamp(1, 10_000) as usize,
            bootstrap_secrets_file: env_path(
                "UEM_BOOTSTRAP_SECRETS_FILE",
                "/data/bootstrap-credentials.txt",
            ),
            bootstrap_log_secrets: env_bool("UEM_BOOTSTRAP_LOG_SECRETS"),
            poll_interval_seconds: env_u64("UEM_POLL_INTERVAL_SECONDS", 30),
            tls_cert_file: env_str("UEM_TLS_CERT_FILE").map(PathBuf::from),
            tls_key_file: env_str("UEM_TLS_KEY_FILE").map(PathBuf::from),
            custom_ca_bundle: env_str("UEM_CUSTOM_CA_BUNDLE").map(PathBuf::from),
            admin_username: env_str("UEM_ADMIN_USER").unwrap_or_else(|| "admin".to_string()),
            admin_password: env_str("UEM_ADMIN_PASSWORD"),
            metrics_bearer_token: env_str("UEM_METRICS_TOKEN"),
            allow_unauthenticated_default: env_bool("UEM_ALLOW_UNAUTHENTICATED_DEFAULT"),
        }
    }

    /// Test-only configuration rooted at `root`, so every path stays inside one temp directory.
    #[cfg(test)]
    pub fn for_test(root: &std::path::Path) -> Self {
        Self {
            listen_addr: "127.0.0.1:0".to_string(),
            data_dir: root.join("data"),
            modules_dir: root.join("modules"),
            scratch_dir: root.join("scratch"),
            log_dir: root.join("logs"),
            archive_dir: root.join("archive"),
            smb_mount_map_raw: String::new(),
            allow_local_storage_for_tests: true,
            flush_interval_minutes: 720,
            archive_after_days: 30,
            scratch_max_bodies: 50,
            scratch_max_body_bytes: 2 * 1024 * 1024,
            upstream_nonstream_timeout_secs: 600,
            upstream_read_timeout_secs: 0,
            max_inflight_streams: 32,
            login_rate_per_min: 3,
            bootstrap_secrets_file: root.join("data").join("bootstrap-credentials.txt"),
            bootstrap_log_secrets: false,
            poll_interval_seconds: 30,
            tls_cert_file: None,
            tls_key_file: None,
            custom_ca_bundle: None,
            admin_username: "admin".to_string(),
            admin_password: Some("test-admin-password".to_string()),
            metrics_bearer_token: None,
            allow_unauthenticated_default: false,
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.tls_cert_file.is_some() ^ self.tls_key_file.is_some() {
            return Err(
                "both UEM_TLS_CERT_FILE and UEM_TLS_KEY_FILE must be set together to enable TLS"
                    .to_string(),
            );
        }
        Ok(())
    }

    pub fn tls_enabled(&self) -> bool {
        self.tls_cert_file.is_some() && self.tls_key_file.is_some()
    }

    pub fn ensure_dirs(&self) -> std::io::Result<()> {
        std::fs::create_dir_all(&self.data_dir)?;
        std::fs::create_dir_all(&self.modules_dir)?;
        Ok(())
    }

    pub fn smb_mount_map(&self) -> crate::storage::SmbMountMap {
        crate::storage::SmbMountMap::parse(&self.smb_mount_map_raw)
    }
}
