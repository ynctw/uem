//! Network-only (SMB/CIFS/NFS) storage path resolution, mountinfo verification, and live
//! read/write + SQLite probe helpers for Scratch and Log Storage locations.

use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Component, Path, PathBuf};
use uuid::Uuid;

/// Accepted Linux filesystem types for network-backed storage mounts.
const ALLOWED_NETWORK_FS: &[&str] = &["cifs", "smb3", "nfs", "nfs4", "fuse.sshfs", "9p"];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StorageTarget {
    Scratch,
    Logs,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SmbMountEntry {
    pub host: String,
    pub share: String,
    pub local_root: PathBuf,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SmbMountMap {
    pub entries: Vec<SmbMountEntry>,
}

impl SmbMountMap {
    /// Parses `UEM_SMB_MOUNT_MAP` entries separated by `;` or `,`.
    /// Each entry has the form `<remote>=<local_mount>`, e.g.:
    /// `\\10.57.1.10\uem=/mnt/smb/uem;smb://nas.local/logs=/mnt/smb/logs`
    pub fn parse(raw: &str) -> Self {
        let mut entries = Vec::new();
        for part in raw.split([';', ',']) {
            let trimmed = part.trim();
            if trimmed.is_empty() {
                continue;
            }
            let Some((remote, local)) = trimmed.split_once('=') else {
                continue;
            };
            let local_trimmed = local.trim();
            if local_trimmed.is_empty() || !local_trimmed.starts_with('/') {
                continue;
            }
            if let Some((host, share, rest)) = parse_smb_uri_or_unc(remote.trim()) {
                if !rest.is_empty() {
                    // Mount map keys represent a share root (`\\host\share` or `smb://host/share`).
                    continue;
                }
                entries.push(SmbMountEntry {
                    host,
                    share,
                    local_root: PathBuf::from(local_trimmed),
                });
            }
        }
        Self { entries }
    }

    pub fn translate(&self, host: &str, share: &str, subpath: &str) -> Option<PathBuf> {
        let h = host.to_ascii_lowercase();
        let s = share.to_ascii_lowercase();
        let entry = self
            .entries
            .iter()
            .find(|e| e.host == h && e.share == s)?;
        if subpath.is_empty() {
            Some(entry.local_root.clone())
        } else {
            Some(entry.local_root.join(subpath))
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedStoragePath {
    pub raw_path: String,
    pub resolved_path: PathBuf,
    pub fs_type: String,
    pub is_network_fs: bool,
}

/// Parses `\\host\share[\sub\path]`, `//host/share[/sub/path]`, or `smb://host/share[/sub/path]`.
/// Returns `(lowercase_host, lowercase_share, relative_posix_subpath)`.
pub fn parse_smb_uri_or_unc(raw: &str) -> Option<(String, String, String)> {
    let trimmed = raw.trim();
    let rest = if trimmed.len() >= 6 && trimmed[..6].eq_ignore_ascii_case("smb://") {
        trimmed[6..].replace('\\', "/")
    } else if let Some(r) = trimmed.strip_prefix("\\\\") {
        r.replace('\\', "/")
    } else {
        let r = trimmed.strip_prefix("//")?;
        r.replace('\\', "/")
    };

    let mut parts = rest.split('/').filter(|s| !s.is_empty());
    let host = parts.next()?.trim().to_ascii_lowercase();
    let share = parts.next()?.trim().to_ascii_lowercase();
    if host.is_empty() || share.is_empty() {
        return None;
    }
    let mut sub_parts = Vec::new();
    for seg in parts {
        if seg == "." || seg == ".." {
            return None;
        }
        sub_parts.push(seg);
    }
    Some((host, share, sub_parts.join("/")))
}

fn has_traversal_or_null(raw: &str) -> bool {
    if raw.contains('\0') {
        return true;
    }
    let normalized = raw.replace('\\', "/");
    Path::new(&normalized)
        .components()
        .any(|c| matches!(c, Component::ParentDir))
}

/// Unescapes octal sequences (`\040` etc.) used by Linux `/proc/self/mountinfo`.
fn unescape_mountinfo_path(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 3 < bytes.len() {
            let o1 = bytes[i + 1];
            let o2 = bytes[i + 2];
            let o3 = bytes[i + 3];
            if (b'0'..=b'3').contains(&o1)
                && (b'0'..=b'7').contains(&o2)
                && (b'0'..=b'7').contains(&o3)
            {
                let val = ((o1 - b'0') << 6) | ((o2 - b'0') << 3) | (o3 - b'0');
                out.push(val);
                i += 4;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Finds the filesystem type of the longest matching mount point for `target` from mountinfo text.
pub fn fs_type_from_mountinfo(target: &Path, mountinfo: &str) -> Option<String> {
    let target_str = target.to_string_lossy();
    let mut best_len = 0usize;
    let mut best_fs: Option<String> = None;

    for line in mountinfo.lines() {
        let Some((left, right)) = line.split_once(" - ") else {
            continue;
        };
        let left_cols: Vec<&str> = left.split_whitespace().collect();
        let right_cols: Vec<&str> = right.split_whitespace().collect();
        if left_cols.len() < 5 || right_cols.is_empty() {
            continue;
        }
        let mount_point = unescape_mountinfo_path(left_cols[4]);
        let fs_type = right_cols[0];

        let matches = if mount_point == "/" {
            target_str.starts_with('/')
        } else {
            target_str == mount_point
                || (target_str.starts_with(&mount_point)
                    && target_str.as_bytes().get(mount_point.len()) == Some(&b'/'))
        };
        if matches && mount_point.len() >= best_len {
            best_len = mount_point.len();
            best_fs = Some(fs_type.to_string());
        }
    }
    best_fs
}

/// Walks up to the nearest existing ancestor of `path` and canonicalizes it so symlinks cannot
/// masquerade a local path as a network mount.
fn canonical_existing_ancestor(path: &Path) -> Result<PathBuf, String> {
    let mut cur = path.to_path_buf();
    loop {
        if cur.exists() {
            return fs::canonicalize(&cur)
                .map_err(|e| format!("failed to canonicalize '{}': {e}", cur.display()));
        }
        if !cur.pop() {
            return Err(format!("no existing ancestor directory for '{}'", path.display()));
        }
    }
}

pub fn is_allowed_network_fs(fs_type: &str) -> bool {
    let lower = fs_type.to_ascii_lowercase();
    ALLOWED_NETWORK_FS.iter().any(|&allowed| allowed == lower)
}

/// Resolves a user-entered storage location (UNC `\\host\share\...`, `smb://host/share/...`, or
/// mounted POSIX path `/mnt/smb/...`) and verifies it resides on a network filesystem unless
/// `allow_local_for_tests` is explicitly enabled.
pub fn resolve_network_path(
    raw: &str,
    mount_map: &SmbMountMap,
    allow_local_for_tests: bool,
) -> Result<ResolvedStoragePath, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("storage path cannot be empty".to_string());
    }
    if has_traversal_or_null(trimmed) {
        return Err("storage path must not contain '..' or null bytes".to_string());
    }

    let resolved_path = if trimmed.starts_with("\\\\")
        || trimmed.starts_with("//")
        || trimmed.to_ascii_lowercase().starts_with("smb://")
    {
        let (host, share, subpath) = parse_smb_uri_or_unc(trimmed).ok_or_else(|| {
            "invalid SMB/UNC path; expected \\\\host\\share\\path or smb://host/share/path"
                .to_string()
        })?;
        mount_map.translate(&host, &share, &subpath).ok_or_else(|| {
            format!(
                "SMB share '\\\\{host}\\{share}' is not mapped in UEM_SMB_MOUNT_MAP (example: UEM_SMB_MOUNT_MAP=\"\\\\{host}\\{share}=/mnt/smb/{share}\")"
            )
        })?
    } else if trimmed.starts_with('/') {
        PathBuf::from(trimmed)
    } else {
        return Err(
            "storage path must be an SMB path (\\\\host\\share\\path or smb://host/share/path) or an absolute mounted network path (/mnt/...)"
                .to_string(),
        );
    };

    if allow_local_for_tests {
        return Ok(ResolvedStoragePath {
            raw_path: trimmed.to_string(),
            resolved_path,
            fs_type: "local-test".to_string(),
            is_network_fs: false,
        });
    }

    let ancestor = canonical_existing_ancestor(&resolved_path)?;
    let mountinfo = fs::read_to_string("/proc/self/mountinfo")
        .map_err(|e| format!("unable to inspect /proc/self/mountinfo: {e}"))?;
    let fs_type = fs_type_from_mountinfo(&ancestor, &mountinfo)
        .ok_or_else(|| format!("unable to determine filesystem type for '{}'", ancestor.display()))?;

    if !is_allowed_network_fs(&fs_type) {
        return Err(format!(
            "path '{}' resolves to local filesystem '{}' ({}); only network mounts ({}) are permitted",
            trimmed,
            fs_type,
            ancestor.display(),
            ALLOWED_NETWORK_FS.join(", ")
        ));
    }

    Ok(ResolvedStoragePath {
        raw_path: trimmed.to_string(),
        resolved_path,
        fs_type,
        is_network_fs: true,
    })
}

/// Executes a real write -> read -> verify -> delete probe at `resolved.resolved_path`.
/// For `StorageTarget::Scratch`, also runs a live SQLite open/write/read/cleanup check in
/// `DELETE` journal mode to confirm SQLite works cleanly on the target share.
pub fn probe_storage_path(
    target: StorageTarget,
    resolved: &ResolvedStoragePath,
) -> Result<(), String> {
    fs::create_dir_all(&resolved.resolved_path).map_err(|e| {
        format!(
            "failed to create directory '{}': {e}",
            resolved.resolved_path.display()
        )
    })?;

    let token = Uuid::new_v4().to_string();
    let probe_file = resolved
        .resolved_path
        .join(format!(".uem-rw-probe-{token}.tmp"));
    let expected = format!("uem-probe:{token}\n");

    fs::write(&probe_file, expected.as_bytes())
        .map_err(|e| format!("write probe failed at '{}': {e}", probe_file.display()))?;

    let read_res = fs::read_to_string(&probe_file)
        .map_err(|e| format!("read probe failed at '{}': {e}", probe_file.display()));
    let _ = fs::remove_file(&probe_file);
    let actual = read_res?;
    if actual != expected {
        return Err("read-back verification mismatch on probe file".to_string());
    }

    if target == StorageTarget::Scratch {
        let sqlite_probe = resolved
            .resolved_path
            .join(format!(".uem-sqlite-probe-{token}.db"));
        let sqlite_res = (|| -> Result<(), String> {
            let conn = Connection::open(&sqlite_probe)
                .map_err(|e| format!("SQLite open failed on scratch path: {e}"))?;
            conn.execute_batch(
                "PRAGMA journal_mode = DELETE;
                 PRAGMA synchronous = NORMAL;
                 PRAGMA busy_timeout = 3000;
                 CREATE TABLE probe (id INTEGER PRIMARY KEY, val TEXT NOT NULL);
                 INSERT INTO probe (val) VALUES ('ok');",
            )
            .map_err(|e| format!("SQLite write probe failed on scratch path: {e}"))?;
            let got: String = conn
                .query_row("SELECT val FROM probe LIMIT 1", [], |r| r.get(0))
                .map_err(|e| format!("SQLite read probe failed on scratch path: {e}"))?;
            if got != "ok" {
                return Err("SQLite read-back mismatch on scratch path".to_string());
            }
            Ok(())
        })();
        let _ = fs::remove_file(&sqlite_probe);
        let _ = fs::remove_file(format!("{}-journal", sqlite_probe.display()));
        sqlite_res?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_smb_mount_map_and_translates_unc_and_uri() {
        let map = SmbMountMap::parse(
            r"\\10.57.1.10\UEM=/mnt/smb/uem; smb://nas.local/Logs=/mnt/smb/logs",
        );
        assert_eq!(map.entries.len(), 2);

        let r1 = resolve_network_path(r"\\10.57.1.10\uem\scratch\sub", &map, true).unwrap();
        assert_eq!(r1.resolved_path, PathBuf::from("/mnt/smb/uem/scratch/sub"));

        let r2 = resolve_network_path("smb://NAS.LOCAL/logs/prod", &map, true).unwrap();
        assert_eq!(r2.resolved_path, PathBuf::from("/mnt/smb/logs/prod"));
    }

    #[test]
    fn rejects_traversal_and_unmapped_smb_shares() {
        let map = SmbMountMap::parse(r"\\10.57.1.10\uem=/mnt/smb/uem");
        assert!(resolve_network_path(r"\\10.57.1.10\uem\..\etc", &map, true).is_err());
        assert!(resolve_network_path(r"\\10.57.1.10\other\logs", &map, true).is_err());
        assert!(resolve_network_path("relative/path", &map, true).is_err());
    }

    #[test]
    fn mountinfo_parser_identifies_network_vs_local_mounts() {
        let sample = "\
22 1 0:21 / / rw,relatime - overlay overlay rw
45 22 0:40 / /mnt/smb/uem rw,relatime - cifs //10.57.1.10/uem rw,vers=3.0
46 22 0:41 / /mnt/nfs/logs rw,relatime - nfs4 10.57.1.20:/exports/logs rw
47 22 0:42 / /scratch rw,relatime - tmpfs tmpfs rw,size=1048576k
";
        assert_eq!(
            fs_type_from_mountinfo(Path::new("/mnt/smb/uem/scratch"), sample).as_deref(),
            Some("cifs")
        );
        assert_eq!(
            fs_type_from_mountinfo(Path::new("/mnt/nfs/logs/2026"), sample).as_deref(),
            Some("nfs4")
        );
        assert_eq!(
            fs_type_from_mountinfo(Path::new("/scratch/telemetry.db"), sample).as_deref(),
            Some("tmpfs")
        );
        assert!(is_allowed_network_fs("cifs"));
        assert!(is_allowed_network_fs("smb3"));
        assert!(is_allowed_network_fs("9p"));
        assert!(!is_allowed_network_fs("overlay"));
        assert!(!is_allowed_network_fs("tmpfs"));
        assert!(!is_allowed_network_fs("ext4"));
    }

    #[test]
    fn probe_verifies_rw_and_sqlite_on_temp_dir() {
        let tmp = std::env::temp_dir().join(format!("uem-storage-test-{}", Uuid::new_v4()));
        let map = SmbMountMap::default();
        let resolved =
            resolve_network_path(tmp.to_str().unwrap(), &map, true).expect("resolve test path");
        probe_storage_path(StorageTarget::Logs, &resolved).expect("logs probe");
        probe_storage_path(StorageTarget::Scratch, &resolved).expect("scratch sqlite probe");
        let _ = fs::remove_dir_all(&tmp);
    }
}
