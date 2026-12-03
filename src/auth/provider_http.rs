//! Hardened HTTP client helpers for external identity providers (JWKS and
//! RFC 7662 OAuth 2.0 token introspection).
//!
//! Enforces:
//! - No HTTP redirects (`redirect::Policy::none()`), preventing open-redirect
//!   SSRF or Authorization-header leakage.
//! - `https://` required off-loopback; `http://` permitted only for loopback
//!   test/sidecar endpoints (`127.0.0.1`, `[::1]`, `localhost`).
//! - Optional custom PEM root CA bundle (`ca_file`).
//! - Hard 1 MiB response-body ceiling read chunk-by-chunk before JSON decode.

use std::net::IpAddr;
use std::time::Duration;

/// Maximum response body read from a JWKS or introspection endpoint (1 MiB).
pub const MAX_PROVIDER_BODY_BYTES: usize = 1024 * 1024;

/// Validate a provider URL (`jwks_url` or `introspection_url`).
///
/// Requires `https://` unless the host is a loopback address (`localhost`,
/// `127.0.0.0/8`, or `::1`), in which case `http://` is also accepted.
pub fn validate_provider_url(url: &str, field: &str) -> Result<(), String> {
    let parsed = reqwest::Url::parse(url).map_err(|e| format!("{field}: invalid URL: {e}"))?;
    match parsed.scheme() {
        "https" => {}
        "http" if url_host_is_loopback(&parsed) => {}
        "http" => {
            return Err(format!(
                "{field}: http:// is only allowed for loopback hosts (127.0.0.1, [::1], localhost); use https://"
            ));
        }
        other => {
            return Err(format!(
                "{field}: unsupported URL scheme '{other}' (expected https://)"
            ));
        }
    }
    if parsed.host_str().is_none() {
        return Err(format!("{field}: URL has no host"));
    }
    Ok(())
}

fn url_host_is_loopback(url: &reqwest::Url) -> bool {
    match url.host_str() {
        Some(h) => host_str_is_loopback(h),
        None => false,
    }
}

/// Check whether a `host:port` or `ldap(s)://` endpoint targets loopback.
pub fn host_str_is_loopback(host: &str) -> bool {
    let trimmed = host.trim().trim_start_matches('[').trim_end_matches(']');
    if trimmed.eq_ignore_ascii_case("localhost") {
        return true;
    }
    trimmed.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

/// Build a hardened `reqwest::Client` with redirects disabled, explicit
/// timeouts, and an optional custom PEM root CA bundle.
pub fn build_http_client(
    timeout: Duration,
    ca_file: Option<&str>,
) -> Result<reqwest::Client, String> {
    let connect_timeout = timeout.min(Duration::from_secs(5));
    let mut builder = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(timeout)
        .connect_timeout(connect_timeout)
        .no_proxy();

    if let Some(path) = ca_file {
        let pem = std::fs::read(path).map_err(|e| format!("reading ca_file {path}: {e}"))?;
        let certs = reqwest::Certificate::from_pem_bundle(&pem)
            .map_err(|e| format!("parsing ca_file {path}: {e}"))?;
        if certs.is_empty() {
            return Err(format!("no certificates found in ca_file {path}"));
        }
        builder = builder.tls_built_in_root_certs(false);
        for cert in certs {
            builder = builder.add_root_certificate(cert);
        }
    }

    builder
        .build()
        .map_err(|e| format!("building provider HTTP client: {e}"))
}

/// Read up to `max_bytes` from an HTTP response body without trusting a giant
/// `Content-Length` allocation.
pub async fn read_bounded_body(
    mut response: reqwest::Response,
    max_bytes: usize,
) -> Result<Vec<u8>, String> {
    if let Some(cl) = response.content_length() {
        if cl > max_bytes as u64 {
            return Err(format!(
                "provider response Content-Length ({cl} bytes) exceeds limit ({max_bytes} bytes)"
            ));
        }
    }
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|e| format!("reading provider response body: {e}"))?
    {
        if body.len().saturating_add(chunk.len()) > max_bytes {
            return Err(format!(
                "provider response body exceeds limit ({max_bytes} bytes)"
            ));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_url_enforces_https_off_loopback() {
        assert!(
            validate_provider_url("https://idp.example.com/.well-known/jwks.json", "jwks_url")
                .is_ok()
        );
        assert!(validate_provider_url("http://127.0.0.1:8080/jwks", "jwks_url").is_ok());
        assert!(validate_provider_url("http://[::1]:8080/jwks", "jwks_url").is_ok());
        assert!(validate_provider_url("http://localhost:8080/jwks", "jwks_url").is_ok());
        assert!(validate_provider_url("http://idp.example.com/jwks", "jwks_url").is_err());
        assert!(validate_provider_url("ftp://127.0.0.1/jwks", "jwks_url").is_err());
    }
}
