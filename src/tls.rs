use reqwest::{Certificate, Client};
use std::path::Path;
use std::time::Duration;

/// Builds the shared outbound HTTP client, optionally loading a custom lab root CA
/// PEM bundle so UEM trusts self-signed lab certificates on upstream endpoints.
/// `read_timeout` bounds a single socket read, so a wedged backend cannot pin a task forever.
/// Pass `None` when upstream responses may idle longer than any fixed value.
pub fn build_http_client(
    custom_ca_bundle: Option<&Path>,
    read_timeout: Option<Duration>,
) -> Result<Client, String> {
    let mut builder = Client::builder()
        .pool_max_idle_per_host(16)
        .pool_idle_timeout(Duration::from_secs(90))
        .connect_timeout(Duration::from_secs(10));

    if let Some(timeout) = read_timeout {
        builder = builder.read_timeout(timeout);
    }

    if let Some(ca_path) = custom_ca_bundle {
        let pem_bytes = std::fs::read(ca_path)
            .map_err(|e| format!("failed to read custom CA bundle {:?}: {e}", ca_path))?;
        let certs = Certificate::from_pem_bundle(&pem_bytes)
            .map_err(|e| format!("invalid PEM in custom CA bundle {:?}: {e}", ca_path))?;
        for cert in certs {
            builder = builder.add_root_certificate(cert);
        }
        tracing::info!(path = ?ca_path, "loaded custom lab root CA bundle for outbound TLS");
    }

    builder
        .build()
        .map_err(|e| format!("failed to build HTTP client: {e}"))
}
