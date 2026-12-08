use argon2::{
    password_hash::{rand_core::OsRng, PasswordHash, PasswordHasher, PasswordVerifier, SaltString},
    Argon2,
};
use hmac::{Hmac, Mac};
use rand::RngCore;
use sha2::{Digest, Sha256};
use std::sync::OnceLock;

type HmacSha256 = Hmac<Sha256>;

pub const SESSION_COOKIE_NAME: &str = "uem_session";

pub fn hash_password(password: &str) -> Result<String, String> {
    let salt = SaltString::generate(&mut OsRng);
    Argon2::default()
        .hash_password(password.as_bytes(), &salt)
        .map(|h| h.to_string())
        .map_err(|e| format!("password hash failed: {e}"))
}

pub fn verify_password(password: &str, hash: &str) -> bool {
    let Ok(parsed) = PasswordHash::new(hash) else {
        return false;
    };
    Argon2::default()
        .verify_password(password.as_bytes(), &parsed)
        .is_ok()
}

/// Constant-work dummy Argon2 verification for unknown usernames to prevent timing oracles.
pub fn dummy_verify_password(password: &str) {
    static DUMMY_HASH: OnceLock<String> = OnceLock::new();
    let hash = DUMMY_HASH.get_or_init(|| {
        hash_password("uem-dummy-timing-guard-password")
            .unwrap_or_else(|_| "$argon2id$v=19$m=19456,t=2,p=1$AAAAAAAAAAAAAAAAAAAAAA$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".to_string())
    });
    let _ = verify_password(password, hash);
}

pub fn generate_secret_hex(num_bytes: usize) -> String {
    let mut buf = vec![0u8; num_bytes];
    rand::thread_rng().fill_bytes(&mut buf);
    hex::encode(buf)
}

pub fn generate_api_key(prefix: &str) -> (String, String, String) {
    let raw = format!("{prefix}_{}", generate_secret_hex(24));
    let key_hash = sha256_hex(&raw);
    let key_prefix = raw.chars().take(16).collect::<String>();
    (raw, key_hash, key_prefix)
}

pub fn sha256_hex(input: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(input.as_bytes());
    hex::encode(hasher.finalize())
}

/// Signs a session token using hex-encoded username so usernames containing `:` or
/// non-cookie-safe characters never corrupt token parsing or `Set-Cookie` headers.
pub fn sign_session(username: &str, exp_unix: i64, secret: &str) -> String {
    let user_hex = hex::encode(username.as_bytes());
    let payload = format!("{user_hex}:{exp_unix}");
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key length");
    mac.update(payload.as_bytes());
    let sig = hex::encode(mac.finalize().into_bytes());
    format!("{payload}:{sig}")
}

pub fn verify_session(token: &str, secret: &str, now_unix: i64) -> Option<String> {
    let parts: Vec<&str> = token.split(':').collect();
    if parts.len() != 3 {
        return None;
    }
    let user_bytes = hex::decode(parts[0]).ok()?;
    let username = String::from_utf8(user_bytes).ok()?;
    let exp_unix: i64 = parts[1].parse().ok()?;
    if exp_unix < now_unix {
        return None;
    }
    let expected = sign_session(&username, exp_unix, secret);
    if constant_time_eq(token.as_bytes(), expected.as_bytes()) {
        Some(username)
    } else {
        None
    }
}

pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let ha = Sha256::digest(a);
    let hb = Sha256::digest(b);
    let mut diff = 0u8;
    for (&x, &y) in ha.iter().zip(hb.iter()) {
        diff |= x ^ y;
    }
    diff == 0 && a.len() == b.len()
}

pub fn extract_bearer(headers: &axum::http::HeaderMap) -> Option<String> {
    let val = headers.get(axum::http::header::AUTHORIZATION)?.to_str().ok()?;
    val.strip_prefix("Bearer ")
        .or_else(|| val.strip_prefix("bearer "))
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

pub fn extract_session_cookie(headers: &axum::http::HeaderMap) -> Option<String> {
    let cookie_hdr = headers.get(axum::http::header::COOKIE)?.to_str().ok()?;
    for part in cookie_hdr.split(';') {
        let trimmed = part.trim();
        if let Some(v) = trimmed.strip_prefix(&format!("{SESSION_COOKIE_NAME}=")) {
            if !v.is_empty() {
                return Some(v.to_string());
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn password_and_session_roundtrip() {
        let h = hash_password("hunter2").unwrap();
        assert!(verify_password("hunter2", &h));
        assert!(!verify_password("wrong", &h));

        let secret = generate_secret_hex(32);
        let tok = sign_session("admin:ops;1", 2_000_000_000, &secret);
        assert!(tok.chars().all(|c| c.is_ascii_alphanumeric() || c == ':'));
        assert_eq!(
            verify_session(&tok, &secret, 1_900_000_000).as_deref(),
            Some("admin:ops;1")
        );
        assert_eq!(verify_session(&tok, &secret, 2_100_000_000), None);
    }
}
