//! JWT Token Validation
//!
//! Verifies JWS-signed JWTs (compact serialization) against a key set:
//! HS256/384/512 (a shared secret), RS256/384/512 and PS256/384/512 (RSA,
//! 2048 to 8192 bits), ES256 / ES384 (P-256 / P-384) and EdDSA (Ed25519).
//! `none`, `crit` headers, and every algorithm outside the configured
//! allow-list are refused. Keys verify only algorithms of their own key family
//! (and only their JWK `alg` when set), preventing RSA/EC-to-HMAC confusion.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::RwLock;
use thiserror::Error;

use super::cache::credential_digest;
use super::config::{claim_strings, lookup_claim, numeric_date, Identity, JwtClaims, JwtConfig};

/// JWT validation errors
#[derive(Debug, Error)]
pub enum JwtError {
    #[error("Invalid token format")]
    InvalidFormat,

    #[error("Token has expired")]
    Expired,

    #[error("Token not yet valid")]
    NotYetValid,

    #[error("Invalid issuer")]
    InvalidIssuer,

    #[error("Invalid audience")]
    InvalidAudience,

    #[error("Invalid signature")]
    InvalidSignature,

    #[error("Key not found: {0}")]
    KeyNotFound(String),

    #[error("Unsupported algorithm: {0}")]
    UnsupportedAlgorithm(String),

    #[error("Failed to decode: {0}")]
    DecodeFailed(String),

    #[error("JWKS fetch failed: {0}")]
    JwksFetchFailed(String),

    /// Kept for SemVer compatibility with `v3.1.0`.
    #[error("Not supported: {0}")]
    NotSupported(String),
}

/// Library default bound on one JWKS request when no HTTP client is supplied.
pub const DEFAULT_JWKS_FETCH_TIMEOUT: Duration = Duration::from_secs(10);

/// Library default cap on a JWKS response body (1 MiB).
pub const DEFAULT_JWKS_MAX_RESPONSE_BYTES: usize = 1024 * 1024;

/// Default minimum interval between on-miss JWKS re-fetches.
pub const DEFAULT_JWKS_MIN_REFRESH_INTERVAL: Duration = Duration::from_secs(10);

/// Supported JWS signature algorithms (RFC 7518).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JwtAlgorithm {
    Hs256,
    Hs384,
    Hs512,
    Rs256,
    Rs384,
    Rs512,
    Ps256,
    Ps384,
    Ps512,
    Es256,
    Es384,
    EdDsa,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyFamily {
    Hmac,
    Rsa,
    EcP256,
    EcP384,
    Ed25519,
}

impl JwtAlgorithm {
    /// Every supported JWS algorithm.
    pub const ALL: [JwtAlgorithm; 12] = [
        Self::Hs256,
        Self::Hs384,
        Self::Hs512,
        Self::Rs256,
        Self::Rs384,
        Self::Rs512,
        Self::Ps256,
        Self::Ps384,
        Self::Ps512,
        Self::Es256,
        Self::Es384,
        Self::EdDsa,
    ];

    /// Parse case-sensitive RFC 7518 algorithm name (`"none"` returns `None`).
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|alg| alg.name() == name)
    }

    /// RFC 7518 algorithm identifier.
    pub fn name(self) -> &'static str {
        match self {
            Self::Hs256 => "HS256",
            Self::Hs384 => "HS384",
            Self::Hs512 => "HS512",
            Self::Rs256 => "RS256",
            Self::Rs384 => "RS384",
            Self::Rs512 => "RS512",
            Self::Ps256 => "PS256",
            Self::Ps384 => "PS384",
            Self::Ps512 => "PS512",
            Self::Es256 => "ES256",
            Self::Es384 => "ES384",
            Self::EdDsa => "EdDSA",
        }
    }

    /// True for symmetric HMAC algorithms (`HS256`, `HS384`, `HS512`).
    pub fn is_hmac(self) -> bool {
        self.family() == KeyFamily::Hmac
    }

    /// Minimum HMAC key size in bytes per RFC 7518 §3.2.
    pub fn min_hmac_key_bytes(self) -> Option<usize> {
        match self {
            Self::Hs256 => Some(32),
            Self::Hs384 => Some(48),
            Self::Hs512 => Some(64),
            _ => None,
        }
    }

    fn family(self) -> KeyFamily {
        match self {
            Self::Hs256 | Self::Hs384 | Self::Hs512 => KeyFamily::Hmac,
            Self::Rs256 | Self::Rs384 | Self::Rs512 | Self::Ps256 | Self::Ps384 | Self::Ps512 => {
                KeyFamily::Rsa
            }
            Self::Es256 => KeyFamily::EcP256,
            Self::Es384 => KeyFamily::EcP384,
            Self::EdDsa => KeyFamily::Ed25519,
        }
    }
}

impl std::fmt::Display for JwtAlgorithm {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

#[derive(Clone)]
enum KeyMaterial {
    Hmac(Vec<u8>),
    Rsa { n: Vec<u8>, e: Vec<u8> },
    EcP256(Vec<u8>),
    EcP384(Vec<u8>),
    Ed25519(ed25519_dalek::VerifyingKey),
}

impl KeyMaterial {
    fn family(&self) -> KeyFamily {
        match self {
            Self::Hmac(_) => KeyFamily::Hmac,
            Self::Rsa { .. } => KeyFamily::Rsa,
            Self::EcP256(_) => KeyFamily::EcP256,
            Self::EcP384(_) => KeyFamily::EcP384,
            Self::Ed25519(_) => KeyFamily::Ed25519,
        }
    }
}

#[derive(Clone)]
struct VerificationKey {
    kid: Option<String>,
    alg: Option<JwtAlgorithm>,
    material: KeyMaterial,
}

impl VerificationKey {
    fn from_jwk(jwk: &Jwk) -> Result<Self, String> {
        if let Some(usage) = jwk.use_.as_deref() {
            if usage != "sig" {
                return Err(format!("\"use\": {usage:?} is not a signature key"));
            }
        }
        let decode = |name: &str, value: &Option<String>| -> Result<Vec<u8>, String> {
            let text = value
                .as_deref()
                .ok_or_else(|| format!("missing {name:?}"))?;
            base64_decode_url_safe(text).map_err(|e| format!("{name:?}: {e}"))
        };
        let material = match jwk.kty.as_str() {
            "oct" => {
                let secret = decode("k", &jwk.k)?;
                if secret.is_empty() {
                    return Err("empty \"k\"".to_string());
                }
                KeyMaterial::Hmac(secret)
            }
            "RSA" => {
                let n = strip_leading_zeros(decode("n", &jwk.n)?);
                let e = strip_leading_zeros(decode("e", &jwk.e)?);
                if n.len() < 256 {
                    return Err(format!(
                        "RSA modulus is {} bits (< 2048-bit minimum)",
                        n.len() * 8
                    ));
                }
                KeyMaterial::Rsa { n, e }
            }
            "EC" => {
                let (len, p384) = match jwk.crv.as_deref() {
                    Some("P-256") => (32, false),
                    Some("P-384") => (48, true),
                    other => return Err(format!("unsupported EC curve {other:?}")),
                };
                let x = decode("x", &jwk.x)?;
                let y = decode("y", &jwk.y)?;
                if x.len() != len || y.len() != len {
                    return Err("EC coordinates have the wrong length".to_string());
                }
                let mut point = Vec::with_capacity(1 + 2 * len);
                point.push(0x04);
                point.extend_from_slice(&x);
                point.extend_from_slice(&y);
                if p384 {
                    KeyMaterial::EcP384(point)
                } else {
                    KeyMaterial::EcP256(point)
                }
            }
            "OKP" => {
                if jwk.crv.as_deref() != Some("Ed25519") {
                    return Err(format!("unsupported OKP curve {:?}", jwk.crv));
                }
                let x = decode("x", &jwk.x)?;
                let bytes: [u8; 32] = x
                    .as_slice()
                    .try_into()
                    .map_err(|_| "Ed25519 key is not 32 bytes".to_string())?;
                KeyMaterial::Ed25519(
                    ed25519_dalek::VerifyingKey::from_bytes(&bytes)
                        .map_err(|e| format!("Ed25519 key: {e}"))?,
                )
            }
            other => return Err(format!("unsupported key type {other:?}")),
        };
        let alg = match jwk.alg.as_deref() {
            None => None,
            Some(name) => {
                let alg = JwtAlgorithm::from_name(name)
                    .ok_or_else(|| format!("unsupported \"alg\": {name:?}"))?;
                if alg.family() != material.family() {
                    return Err(format!(
                        "\"alg\": {name:?} does not match key type {:?}",
                        jwk.kty
                    ));
                }
                if let (KeyMaterial::Hmac(secret), Some(min_len)) =
                    (&material, alg.min_hmac_key_bytes())
                {
                    if secret.len() < min_len {
                        return Err(format!(
                            "HMAC key for {alg} is {} bytes (< {min_len} minimum)",
                            secret.len()
                        ));
                    }
                }
                Some(alg)
            }
        };
        Ok(Self {
            kid: jwk.kid.clone(),
            alg,
            material,
        })
    }

    fn supports(&self, alg: JwtAlgorithm) -> bool {
        if self.material.family() != alg.family() || self.alg.is_some_and(|own| own != alg) {
            return false;
        }
        if let (KeyMaterial::Hmac(secret), Some(min_len)) =
            (&self.material, alg.min_hmac_key_bytes())
        {
            if secret.len() < min_len {
                return false;
            }
        }
        true
    }

    fn verify(&self, alg: JwtAlgorithm, message: &[u8], signature: &[u8]) -> bool {
        use hmac::{Hmac, Mac};
        if !self.supports(alg) {
            return false;
        }
        match &self.material {
            KeyMaterial::Hmac(secret) => match alg {
                JwtAlgorithm::Hs256 => Hmac::<sha2::Sha256>::new_from_slice(secret)
                    .ok()
                    .and_then(|mut m| {
                        m.update(message);
                        m.verify_slice(signature).ok()
                    })
                    .is_some(),
                JwtAlgorithm::Hs384 => Hmac::<sha2::Sha384>::new_from_slice(secret)
                    .ok()
                    .and_then(|mut m| {
                        m.update(message);
                        m.verify_slice(signature).ok()
                    })
                    .is_some(),
                _ => Hmac::<sha2::Sha512>::new_from_slice(secret)
                    .ok()
                    .and_then(|mut m| {
                        m.update(message);
                        m.verify_slice(signature).ok()
                    })
                    .is_some(),
            },
            KeyMaterial::Rsa { n, e } => {
                let Some(pkcs1_der) = encode_rsa_pkcs1_pubkey(n, e) else {
                    return false;
                };
                let scheme = match alg {
                    JwtAlgorithm::Rs256 => rustls::SignatureScheme::RSA_PKCS1_SHA256,
                    JwtAlgorithm::Rs384 => rustls::SignatureScheme::RSA_PKCS1_SHA384,
                    JwtAlgorithm::Rs512 => rustls::SignatureScheme::RSA_PKCS1_SHA512,
                    JwtAlgorithm::Ps256 => rustls::SignatureScheme::RSA_PSS_SHA256,
                    JwtAlgorithm::Ps384 => rustls::SignatureScheme::RSA_PSS_SHA384,
                    _ => rustls::SignatureScheme::RSA_PSS_SHA512,
                };
                verify_via_rustls_scheme(scheme, &pkcs1_der, message, signature)
            }
            KeyMaterial::EcP256(point) => {
                let Some(asn1_sig) = encode_ecdsa_fixed_to_asn1(signature, 32) else {
                    return false;
                };
                verify_via_rustls_scheme(
                    rustls::SignatureScheme::ECDSA_NISTP256_SHA256,
                    point,
                    message,
                    &asn1_sig,
                )
            }
            KeyMaterial::EcP384(point) => {
                let Some(asn1_sig) = encode_ecdsa_fixed_to_asn1(signature, 48) else {
                    return false;
                };
                verify_via_rustls_scheme(
                    rustls::SignatureScheme::ECDSA_NISTP384_SHA384,
                    point,
                    message,
                    &asn1_sig,
                )
            }
            KeyMaterial::Ed25519(key) => ed25519_dalek::Signature::from_slice(signature)
                .and_then(|s| key.verify_strict(message, &s))
                .is_ok(),
        }
    }
}

fn encode_asn1_tlv(tag: u8, payload: &[u8]) -> Vec<u8> {
    let len = payload.len();
    let mut out = Vec::with_capacity(6 + len);
    out.push(tag);
    if len < 128 {
        out.push(len as u8);
    } else if len < 256 {
        out.push(0x81);
        out.push(len as u8);
    } else if len < 65536 {
        out.push(0x82);
        out.push((len >> 8) as u8);
        out.push(len as u8);
    } else {
        let be = len.to_be_bytes();
        let first_nz = be.iter().position(|&b| b != 0).unwrap_or(be.len() - 1);
        let len_bytes = &be[first_nz..];
        out.push(0x80 | (len_bytes.len() as u8));
        out.extend_from_slice(len_bytes);
    }
    out.extend_from_slice(payload);
    out
}

fn encode_asn1_positive_int(unsigned_be: &[u8]) -> Option<Vec<u8>> {
    let first_nz = unsigned_be.iter().position(|&b| b != 0)?;
    let trimmed = &unsigned_be[first_nz..];
    let mut body = Vec::with_capacity(trimmed.len() + 1);
    if trimmed[0] & 0x80 != 0 {
        body.push(0x00);
    }
    body.extend_from_slice(trimmed);
    Some(encode_asn1_tlv(0x02, &body))
}

fn encode_rsa_pkcs1_pubkey(n: &[u8], e: &[u8]) -> Option<Vec<u8>> {
    let mut seq = encode_asn1_positive_int(n)?;
    seq.extend(encode_asn1_positive_int(e)?);
    Some(encode_asn1_tlv(0x30, &seq))
}

fn encode_ecdsa_fixed_to_asn1(sig: &[u8], coord_len: usize) -> Option<Vec<u8>> {
    if sig.len() != coord_len * 2 {
        return None;
    }
    let mut seq = encode_asn1_positive_int(&sig[..coord_len])?;
    seq.extend(encode_asn1_positive_int(&sig[coord_len..])?);
    Some(encode_asn1_tlv(0x30, &seq))
}

fn verify_via_rustls_scheme(
    scheme: rustls::SignatureScheme,
    public_key: &[u8],
    message: &[u8],
    signature: &[u8],
) -> bool {
    let provider = rustls::crypto::ring::default_provider();
    let Some((_, algs)) = provider
        .signature_verification_algorithms
        .mapping
        .iter()
        .find(|(s, _)| *s == scheme)
    else {
        return false;
    };
    let Some(alg) = algs.first() else {
        return false;
    };
    alg.verify_signature(public_key, message, signature).is_ok()
}

fn strip_leading_zeros(mut bytes: Vec<u8>) -> Vec<u8> {
    let zeros = bytes.iter().take_while(|b| **b == 0).count();
    let keep_from = zeros.min(bytes.len().saturating_sub(1));
    bytes.drain(..keep_from);
    bytes
}

#[derive(Clone, Default)]
struct KeySet {
    keys: Vec<VerificationKey>,
}

impl KeySet {
    fn select(&self, alg: JwtAlgorithm, kid: Option<&str>) -> Result<&VerificationKey, JwtError> {
        let compatible = || self.keys.iter().filter(|k| k.supports(alg));
        if let Some(kid) = kid {
            if let Some(key) = compatible().find(|k| k.kid.as_deref() == Some(kid)) {
                return Ok(key);
            }
        }
        let mut candidates = compatible().filter(|k| kid.is_none() || k.kid.is_none());
        match (candidates.next(), candidates.next()) {
            (Some(key), None) => Ok(key),
            (Some(_), Some(_)) => Err(JwtError::KeyNotFound(format!(
                "the token names no key id and several {alg} keys are loaded"
            ))),
            (None, _) => Err(JwtError::KeyNotFound(match kid {
                Some(kid) => format!("no {alg} key with kid {kid:?}"),
                None => format!("no {alg} key"),
            })),
        }
    }
}

struct VerifiedToken {
    claims: serde_json::Map<String, serde_json::Value>,
}

/// JWT validator
pub struct JwtValidator {
    config: JwtConfig,
    allowed: Vec<JwtAlgorithm>,
    groups_claim: Option<String>,
    tenant_claim: Option<String>,
    jwks_min_refresh_interval: Duration,
    max_age: Option<Duration>,
    keys: RwLock<Arc<KeySet>>,
    last_refresh: Arc<RwLock<Option<Instant>>>,
    last_attempt: parking_lot::Mutex<Option<Instant>>,
    refresh_gate: tokio::sync::Mutex<()>,
    http: Option<(reqwest::Client, usize)>,
    default_http: std::sync::OnceLock<Option<reqwest::Client>>,
    fetches: AtomicU64,
    fetch_failures: AtomicU64,
}

impl JwtValidator {
    /// Create a new JWT validator. Unknown algorithm names and `"none"` are never accepted.
    pub fn new(config: JwtConfig) -> Self {
        let allowed = config
            .allowed_algorithms
            .iter()
            .filter_map(|name| JwtAlgorithm::from_name(name))
            .collect();
        Self {
            config,
            allowed,
            groups_claim: Some("groups".to_string()),
            tenant_claim: Some("tenant_id".to_string()),
            jwks_min_refresh_interval: DEFAULT_JWKS_MIN_REFRESH_INTERVAL,
            max_age: None,
            keys: RwLock::new(Arc::new(KeySet::default())),
            last_refresh: Arc::new(RwLock::new(None)),
            last_attempt: parking_lot::Mutex::new(None),
            refresh_gate: tokio::sync::Mutex::new(()),
            http: None,
            default_http: std::sync::OnceLock::new(),
            fetches: AtomicU64::new(0),
            fetch_failures: AtomicU64::new(0),
        }
    }

    /// Fetch `jwks_url` with `client` and refuse bodies larger than `max_response_bytes`.
    pub fn with_http_client(mut self, client: reqwest::Client, max_response_bytes: usize) -> Self {
        self.http = Some((client, max_response_bytes));
        self
    }

    /// Claim path read into `Identity::groups`.
    pub fn with_groups_claim(mut self, claim: Option<String>) -> Self {
        self.groups_claim = claim;
        self
    }

    /// Claim path read into `Identity::tenant_id`.
    pub fn with_tenant_claim(mut self, claim: Option<String>) -> Self {
        self.tenant_claim = claim;
        self
    }

    /// Minimum interval between on-miss JWKS refreshes.
    pub fn with_jwks_min_refresh_interval(mut self, interval: Duration) -> Self {
        self.jwks_min_refresh_interval = interval;
        self
    }

    /// Maximum token age (`now - iat`) before rejection; requires `iat` to be present.
    pub fn with_max_age(mut self, max_age: Option<Duration>) -> Self {
        self.max_age = max_age;
        self
    }

    /// Validate a JWT token and return claims.
    pub fn validate(&self, token: &str) -> Result<JwtClaims, JwtError> {
        let verified = self.verify_token(token)?;
        JwtClaims::from_claims(&verified.claims).map_err(JwtError::DecodeFailed)
    }

    /// Validate token and convert to [`Identity`].
    pub fn validate_to_identity(&self, token: &str) -> Result<Identity, JwtError> {
        let verified = self.verify_token(token)?;
        self.identity_from_claims(verified.claims)
    }

    fn identity_from_claims(
        &self,
        claims: serde_json::Map<String, serde_json::Value>,
    ) -> Result<Identity, JwtError> {
        let claims: HashMap<String, serde_json::Value> = claims.into_iter().collect();
        let user_claim = &self.config.user_id_claim;
        let user = lookup_claim(&claims, user_claim)
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                JwtError::DecodeFailed(format!("token has no string claim {user_claim:?}"))
            })?
            .to_string();
        let strings = |name: &Option<String>| {
            name.as_deref()
                .and_then(|n| lookup_claim(&claims, n))
                .map(claim_strings)
                .unwrap_or_default()
        };
        let mut identity = Identity::new(user, "jwt");
        identity.name = claims
            .get("name")
            .and_then(|v| v.as_str())
            .map(String::from);
        identity.email = claims
            .get("email")
            .and_then(|v| v.as_str())
            .map(String::from);
        identity.roles = strings(&self.config.roles_claim);
        identity.groups = strings(&self.groups_claim);
        identity.tenant_id = self
            .tenant_claim
            .as_deref()
            .and_then(|n| lookup_claim(&claims, n))
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(String::from);
        identity.claims = claims;
        Ok(identity)
    }

    fn verify_token(&self, token: &str) -> Result<VerifiedToken, JwtError> {
        let mut parts = token.split('.');
        let (Some(header_b64), Some(payload_b64), Some(signature_b64), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(JwtError::InvalidFormat);
        };
        if header_b64.is_empty() || payload_b64.is_empty() || signature_b64.is_empty() {
            return Err(JwtError::InvalidFormat);
        }
        let header = self.decode_header(header_b64)?;
        let alg_name = header.alg.as_str();
        let alg = JwtAlgorithm::from_name(alg_name)
            .filter(|alg| self.allowed.contains(alg))
            .ok_or_else(|| JwtError::UnsupportedAlgorithm(alg_name.to_string()))?;
        let signature =
            base64_decode_url_safe(signature_b64).map_err(|_| JwtError::InvalidFormat)?;
        let keys = self.keys.read().clone();
        let key = keys.select(alg, header.kid.as_deref())?;
        let signing_input_len = header_b64.len() + 1 + payload_b64.len();
        let message = &token.as_bytes()[..signing_input_len];
        if !key.verify(alg, message, &signature) {
            return Err(JwtError::InvalidSignature);
        }
        let payload = base64_decode_url_safe(payload_b64).map_err(|_| JwtError::InvalidFormat)?;
        let claims: serde_json::Map<String, serde_json::Value> =
            serde_json::from_slice(&payload)
                .map_err(|e| JwtError::DecodeFailed(format!("claims: {e}")))?;
        self.check_registered_claims(&claims)?;
        Ok(VerifiedToken { claims })
    }

    fn check_registered_claims(
        &self,
        raw_claims: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<(), JwtError> {
        let now = chrono::Utc::now().timestamp();
        let skew = i64::try_from(self.config.clock_skew.as_secs()).unwrap_or(i64::MAX);
        let date = |name: &str| -> Result<Option<i64>, JwtError> {
            match raw_claims.get(name) {
                None => Ok(None),
                Some(value) => numeric_date(value)
                    .map(Some)
                    .ok_or_else(|| JwtError::DecodeFailed(format!("{name} is not a NumericDate"))),
            }
        };

        let exp = date("exp")?.ok_or_else(|| JwtError::DecodeFailed("no exp".to_string()))?;
        if now > exp.saturating_add(skew) {
            return Err(JwtError::Expired);
        }
        if let Some(nbf) = date("nbf")? {
            if now.saturating_add(skew) < nbf {
                return Err(JwtError::NotYetValid);
            }
        }
        if !self.config.allowed_issuers.is_empty() {
            if !raw_claims.contains_key("iss") {
                return Err(JwtError::InvalidIssuer);
            }
            let iss = raw_claims.get("iss").and_then(|v| v.as_str());
            if !iss.is_some_and(|iss| self.config.allowed_issuers.contains(iss)) {
                return Err(JwtError::InvalidIssuer);
            }
        }
        if let Some(required) = &self.config.required_audience {
            let matches_aud = match raw_claims.get("aud") {
                Some(serde_json::Value::String(s)) => s == required,
                Some(serde_json::Value::Array(items)) => items
                    .iter()
                    .any(|item| item.as_str() == Some(required.as_str())),
                _ => false,
            };
            if !matches_aud {
                return Err(JwtError::InvalidAudience);
            }
        }
        let iat = date("iat")?;
        if let Some(iat) = iat {
            if iat > now.saturating_add(skew) {
                return Err(JwtError::NotYetValid);
            }
        }
        if let Some(max_age) = self.max_age {
            if !raw_claims.contains_key("iat") {
                return Err(JwtError::DecodeFailed("no iat".to_string()));
            }
            let iat = iat.ok_or_else(|| JwtError::DecodeFailed("no iat".to_string()))?;
            let max_age = i64::try_from(max_age.as_secs()).unwrap_or(i64::MAX);
            if now.saturating_sub(iat) > max_age.saturating_add(skew) {
                return Err(JwtError::Expired);
            }
        }
        Ok(())
    }

    fn decode_header(&self, header_b64: &str) -> Result<JwtHeader, JwtError> {
        let decoded = base64_decode_url_safe(header_b64).map_err(|_| JwtError::InvalidFormat)?;
        let raw: serde_json::Map<String, serde_json::Value> =
            serde_json::from_slice(&decoded).map_err(|_| JwtError::InvalidFormat)?;
        if raw.contains_key("crit") {
            return Err(JwtError::DecodeFailed(
                "unsupported critical header parameters".to_string(),
            ));
        }
        serde_json::from_value(serde_json::Value::Object(raw)).map_err(|_| JwtError::InvalidFormat)
    }

    /// Install a static HS256 signing key (verifies HS256 only).
    ///
    /// Note: `JwtValidator::set_hs256_secret` accepts any non-empty key for library
    /// backward compatibility with `v3.1.0` unit tests when called directly; the
    /// daemon's `AuthGateway` enforces RFC 7518 §3.2 minimum key lengths at config load.
    pub fn set_hs256_secret(&self, kid: Option<String>, secret: &[u8]) {
        self.install(KeySet {
            keys: vec![VerificationKey {
                kid,
                alg: Some(JwtAlgorithm::Hs256),
                material: KeyMaterial::Hmac(secret.to_vec()),
            }],
        });
    }

    /// Install a static HMAC secret for allowed HS* algorithms (enforcing RFC 7518 key size in `supports`).
    pub fn set_hmac_secret(&self, kid: Option<String>, secret: &[u8]) {
        self.install(KeySet {
            keys: vec![VerificationKey {
                kid,
                alg: None,
                material: KeyMaterial::Hmac(secret.to_vec()),
            }],
        });
    }

    /// Replace the key set with usable signature keys from `jwks`.
    pub fn load_jwks(&self, jwks: &Jwks) -> Result<usize, JwtError> {
        let mut set = KeySet::default();
        let mut skipped = Vec::new();
        for jwk in &jwks.keys {
            match VerificationKey::from_jwk(jwk) {
                Ok(key) => set.keys.push(key),
                Err(why) => skipped.push(format!("{:?}: {why}", jwk.kid)),
            }
        }
        if set.keys.is_empty() {
            return Err(JwtError::JwksFetchFailed(format!(
                "the key set holds no usable signature key ({} skipped: {})",
                skipped.len(),
                skipped.join("; ")
            )));
        }
        if !skipped.is_empty() {
            tracing::debug!(skipped = ?skipped, "JWKS keys skipped");
        }
        let count = set.keys.len();
        self.install(set);
        Ok(count)
    }

    /// Parse a JWKS JSON document and install its keys.
    pub fn load_jwks_json(&self, document: &[u8]) -> Result<usize, JwtError> {
        let jwks: Jwks = serde_json::from_slice(document)
            .map_err(|e| JwtError::JwksFetchFailed(format!("not a JWKS document: {e}")))?;
        self.load_jwks(&jwks)
    }

    fn install(&self, set: KeySet) {
        *self.keys.write() = Arc::new(set);
        *self.last_refresh.write() = Some(Instant::now());
    }

    /// Fetch `jwks_url` under `refresh_gate` and install its keys.
    pub async fn refresh_jwks(&self) -> Result<(), JwtError> {
        let _gate = self.refresh_gate.lock().await;
        self.fetch_and_install().await.map(|_| ())
    }

    /// Fetch `jwks_url` under `refresh_gate` only if keys are missing or `jwks_refresh_interval` elapsed.
    pub async fn refresh_jwks_if_due(&self) -> Result<bool, JwtError> {
        if self.config.jwks_url.is_empty() {
            return Ok(false);
        }
        let _gate = self.refresh_gate.lock().await;
        if self.has_keys() && !self.needs_refresh() {
            return Ok(false);
        }
        self.fetch_and_install().await.map(|_| true)
    }

    /// Fetch `jwks_url` on initial empty key set or unknown `kid`, serialized via
    /// `refresh_gate` and rate-limited by `jwks_min_refresh_interval`.
    pub async fn refresh_jwks_on_miss(&self) -> Result<bool, JwtError> {
        if self.config.jwks_url.is_empty() {
            return Ok(false);
        }
        let _gate = self.refresh_gate.lock().await;
        let recent = self
            .last_attempt
            .lock()
            .is_some_and(|at| at.elapsed() < self.jwks_min_refresh_interval);
        if recent {
            return Ok(false);
        }
        self.fetch_and_install().await.map(|_| true)
    }

    async fn fetch_and_install(&self) -> Result<usize, JwtError> {
        *self.last_attempt.lock() = Some(Instant::now());
        let result = match self.fetch_document().await {
            Ok(body) => self.load_jwks_json(&body),
            Err(e) => Err(e),
        };
        match &result {
            Ok(_) => self.fetches.fetch_add(1, Ordering::Relaxed),
            Err(_) => self.fetch_failures.fetch_add(1, Ordering::Relaxed),
        };
        result
    }

    async fn fetch_document(&self) -> Result<Vec<u8>, JwtError> {
        let url = &self.config.jwks_url;
        if url.is_empty() {
            return Err(JwtError::JwksFetchFailed(
                "no jwks_url configured".to_string(),
            ));
        }
        super::provider_http::validate_provider_url(url, "jwks_url")
            .map_err(JwtError::JwksFetchFailed)?;
        let (client, max_bytes) = match &self.http {
            Some((client, max)) => (client.clone(), *max),
            None => {
                let client = self
                    .default_http
                    .get_or_init(|| {
                        super::provider_http::build_http_client(DEFAULT_JWKS_FETCH_TIMEOUT, None)
                            .ok()
                    })
                    .clone()
                    .ok_or_else(|| {
                        JwtError::JwksFetchFailed("could not build an HTTP client".to_string())
                    })?;
                (client, DEFAULT_JWKS_MAX_RESPONSE_BYTES)
            }
        };
        let response = client
            .get(url)
            .header(reqwest::header::ACCEPT, "application/json")
            .send()
            .await
            .map_err(|e| JwtError::JwksFetchFailed(format!("{url}: {e}")))?;
        if !response.status().is_success() {
            return Err(JwtError::JwksFetchFailed(format!(
                "{url} answered HTTP {}",
                response.status()
            )));
        }
        super::provider_http::read_bounded_body(response, max_bytes)
            .await
            .map_err(|e| JwtError::JwksFetchFailed(format!("{url}: {e}")))
    }

    /// Check if JWKS needs refresh (false when `jwks_url` is empty).
    pub fn needs_refresh(&self) -> bool {
        if self.config.jwks_url.is_empty() {
            return false;
        }
        match *self.last_refresh.read() {
            Some(last) => last.elapsed() > self.config.jwks_refresh_interval,
            None => true,
        }
    }

    /// Whether any verification key is currently installed.
    pub fn has_keys(&self) -> bool {
        !self.keys.read().keys.is_empty()
    }

    /// Number of verification keys currently installed.
    pub fn key_count(&self) -> usize {
        self.keys.read().keys.len()
    }

    /// `(successful, failed)` JWKS fetches so far.
    pub fn fetch_stats(&self) -> (u64, u64) {
        (
            self.fetches.load(Ordering::Relaxed),
            self.fetch_failures.load(Ordering::Relaxed),
        )
    }

    /// Configured JWKS URL.
    pub fn jwks_url(&self) -> &str {
        &self.config.jwks_url
    }

    /// Underlying `JwtConfig`.
    pub fn config(&self) -> &JwtConfig {
        &self.config
    }

    /// Last successful key load timestamp.
    pub fn last_refresh_time(&self) -> Option<Instant> {
        *self.last_refresh.read()
    }
}

/// JWT header
#[derive(Debug, serde::Deserialize)]
pub struct JwtHeader {
    /// Algorithm
    pub alg: String,

    /// Token type
    #[serde(default)]
    pub typ: Option<String>,

    /// Key ID
    #[serde(default)]
    pub kid: Option<String>,
}

/// JSON Web Key Set
#[derive(Debug, Clone, Default, serde::Deserialize)]
pub struct Jwks {
    /// Keys in the set
    pub keys: Vec<Jwk>,
}

impl Jwks {
    /// Create an empty JWKS
    pub fn empty() -> Self {
        Self { keys: Vec::new() }
    }

    /// Get key by ID
    pub fn get_key(&self, kid: &str) -> Option<&Jwk> {
        self.keys.iter().find(|k| k.kid.as_deref() == Some(kid))
    }

    /// Check if JWKS has any keys
    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }
}

/// JSON Web Key
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct Jwk {
    /// Key type (e.g., "RSA", "EC", "OKP", "oct")
    pub kty: String,

    /// Key ID
    #[serde(default)]
    pub kid: Option<String>,

    /// Algorithm
    #[serde(default)]
    pub alg: Option<String>,

    /// Key use ("sig" or "enc")
    #[serde(rename = "use", default)]
    pub use_: Option<String>,

    /// RSA modulus
    #[serde(default)]
    pub n: Option<String>,

    /// RSA exponent
    #[serde(default)]
    pub e: Option<String>,

    /// EC / OKP x coordinate
    #[serde(default)]
    pub x: Option<String>,

    /// EC y coordinate
    #[serde(default)]
    pub y: Option<String>,

    /// EC / OKP curve
    #[serde(default)]
    pub crv: Option<String>,

    /// Symmetric key material (redacted in `Debug`)
    #[serde(default)]
    pub k: Option<String>,
}

impl std::fmt::Debug for Jwk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Jwk")
            .field("kty", &self.kty)
            .field("kid", &self.kid)
            .field("alg", &self.alg)
            .field("use", &self.use_)
            .field("crv", &self.crv)
            .field("k", &self.k.as_ref().map(|_| "<redacted>"))
            .finish_non_exhaustive()
    }
}

fn base64_decode_url_safe(input: &str) -> Result<Vec<u8>, base64::DecodeError> {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
    URL_SAFE_NO_PAD.decode(input)
}

struct CachedClaims {
    claims: JwtClaims,
    expires_at: Instant,
    seq: u64,
}

/// Cache for validated tokens, keyed by SHA-256 digest of the token (raw token
/// is never retained) and clamped to the token's `exp`.
pub struct TokenCache {
    entries: HashMap<[u8; 32], CachedClaims>,
    max_size: usize,
    ttl: Duration,
    seq: u64,
}

impl TokenCache {
    /// Create a new token cache.
    pub fn new(max_size: usize, ttl: Duration) -> Self {
        Self {
            entries: HashMap::new(),
            max_size,
            ttl,
            seq: 0,
        }
    }

    fn key(token: &str) -> [u8; 32] {
        credential_digest(b"jwt-token-cache", &[token.as_bytes()])
    }

    /// Get cached claims for a token.
    pub fn get(&self, token: &str) -> Option<&JwtClaims> {
        if self.max_size == 0 {
            return None;
        }
        let now = Instant::now();
        self.entries
            .get(&Self::key(token))
            .filter(|c| now < c.expires_at)
            .map(|c| &c.claims)
    }

    /// Cache validated claims (clamped to `claims.exp`).
    pub fn insert(&mut self, token: String, claims: JwtClaims) {
        if self.max_size == 0 || self.ttl.is_zero() {
            return;
        }
        let effective_ttl = super::cache::clamp_ttl_to_exp(self.ttl, Some(claims.exp));
        if effective_ttl.is_zero() {
            return;
        }
        let Some(expires_at) = Instant::now().checked_add(effective_ttl) else {
            return;
        };
        let key = Self::key(&token);
        if self.entries.len() >= self.max_size && !self.entries.contains_key(&key) {
            self.evict_expired();
            if self.entries.len() >= self.max_size {
                if let Some((&oldest_key, _)) = self.entries.iter().min_by_key(|(_, v)| v.seq) {
                    self.entries.remove(&oldest_key);
                }
            }
        }
        self.seq = self.seq.wrapping_add(1);
        self.entries.insert(
            key,
            CachedClaims {
                claims,
                expires_at,
                seq: self.seq,
            },
        );
    }

    /// Remove expired entries.
    pub fn evict_expired(&mut self) {
        let now = Instant::now();
        self.entries.retain(|_, c| now < c.expires_at);
    }

    /// Clear all cached tokens.
    pub fn clear(&mut self) {
        self.entries.clear();
    }

    /// Get cache size.
    pub fn len(&self) -> usize {
        let now = Instant::now();
        self.entries.values().filter(|c| now < c.expires_at).count()
    }

    /// Check if cache is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl Default for TokenCache {
    fn default() -> Self {
        Self::new(1000, Duration::from_secs(60))
    }
}

#[cfg(test)]
pub(crate) mod test_keys {
    use super::*;
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};

    pub(crate) fn b64(d: &[u8]) -> String {
        URL_SAFE_NO_PAD.encode(d)
    }

    pub(crate) fn signing_input(alg: &str, kid: Option<&str>, claims_json: &str) -> String {
        let header = match kid {
            Some(kid) => format!(r#"{{"alg":"{alg}","typ":"JWT","kid":"{kid}"}}"#),
            None => format!(r#"{{"alg":"{alg}","typ":"JWT"}}"#),
        };
        format!("{}.{}", b64(header.as_bytes()), b64(claims_json.as_bytes()))
    }

    pub(crate) fn hs_token(alg: &str, secret: &[u8], kid: Option<&str>, claims: &str) -> String {
        use hmac::{Hmac, Mac};
        let input = signing_input(alg, kid, claims);
        let tag: Vec<u8> = match alg {
            "HS384" => {
                let mut m = Hmac::<sha2::Sha384>::new_from_slice(secret).unwrap();
                m.update(input.as_bytes());
                m.finalize().into_bytes().to_vec()
            }
            "HS512" => {
                let mut m = Hmac::<sha2::Sha512>::new_from_slice(secret).unwrap();
                m.update(input.as_bytes());
                m.finalize().into_bytes().to_vec()
            }
            _ => {
                let mut m = Hmac::<sha2::Sha256>::new_from_slice(secret).unwrap();
                m.update(input.as_bytes());
                m.finalize().into_bytes().to_vec()
            }
        };
        format!("{input}.{}", b64(&tag))
    }

    pub(crate) fn ed25519_pair(kid: &str) -> (ed25519_dalek::SigningKey, Jwk) {
        use rand::RngCore;
        let mut seed = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut seed);
        let signing = ed25519_dalek::SigningKey::from_bytes(&seed);
        let verifying = signing.verifying_key();
        let jwk = Jwk {
            kty: "OKP".to_string(),
            kid: Some(kid.to_string()),
            alg: Some("EdDSA".to_string()),
            use_: Some("sig".to_string()),
            n: None,
            e: None,
            x: Some(b64(verifying.as_bytes())),
            y: None,
            crv: Some("Ed25519".to_string()),
            k: None,
        };
        (signing, jwk)
    }

    pub(crate) fn ed_token(
        key: &ed25519_dalek::SigningKey,
        kid: Option<&str>,
        claims: &str,
    ) -> String {
        use ed25519_dalek::Signer;
        let input = signing_input("EdDSA", kid, claims);
        let sig = key.sign(input.as_bytes());
        format!("{input}.{}", b64(&sig.to_bytes()))
    }

    fn read_der_tlv(input: &[u8]) -> (u8, &[u8], &[u8]) {
        let tag = input[0];
        let first = input[1];
        let (len, start) = if first & 0x80 == 0 {
            (usize::from(first), 2)
        } else {
            let n = usize::from(first & 0x7f);
            let mut acc = 0usize;
            for &b in &input[2..2 + n] {
                acc = (acc << 8) | usize::from(b);
            }
            (acc, 2 + n)
        };
        (tag, &input[start..start + len], &input[start + len..])
    }

    fn spki_bit_string_payload(spki_der: &[u8]) -> &[u8] {
        let (0x30, seq, _) = read_der_tlv(spki_der) else {
            panic!("invalid SPKI SEQUENCE")
        };
        let (0x30, _alg, rest) = read_der_tlv(seq) else {
            panic!("invalid SPKI algorithm")
        };
        let (0x03, bit_str, _) = read_der_tlv(rest) else {
            panic!("invalid SPKI BIT STRING")
        };
        assert_eq!(bit_str[0], 0);
        &bit_str[1..]
    }

    fn asn1_ecdsa_to_fixed(der: &[u8], coord_len: usize) -> Vec<u8> {
        let (0x30, seq, _) = read_der_tlv(der) else {
            panic!("invalid ECDSA DER sig")
        };
        let (0x02, r_raw, rest) = read_der_tlv(seq) else {
            panic!("invalid ECDSA r")
        };
        let (0x02, s_raw, _) = read_der_tlv(rest) else {
            panic!("invalid ECDSA s")
        };
        let mut out = vec![0u8; coord_len * 2];
        for (idx, raw) in [r_raw, s_raw].into_iter().enumerate() {
            let trimmed = strip_leading_zeros(raw.to_vec());
            assert!(trimmed.len() <= coord_len);
            let start = idx * coord_len + (coord_len - trimmed.len());
            out[start..start + trimmed.len()].copy_from_slice(&trimmed);
        }
        out
    }

    pub(crate) fn es256_pair(kid: &str) -> (Arc<dyn rustls::sign::SigningKey>, Jwk) {
        use rustls::pki_types::pem::PemObject;
        use rustls::pki_types::PrivateKeyDer;
        let pem_path = format!(
            "{}/tests/fixtures/tls/server-ec.pkcs8.pem",
            env!("CARGO_MANIFEST_DIR")
        );
        let pem = std::fs::read(&pem_path).unwrap();
        let key_der = PrivateKeyDer::from_pem_slice(&pem).unwrap();
        let kp = rustls::crypto::ring::sign::any_ecdsa_type(&key_der).unwrap();
        let spki = kp.public_key().unwrap();
        let pub_bytes = spki_bit_string_payload(spki.as_ref());
        assert_eq!(pub_bytes[0], 0x04);
        assert_eq!(pub_bytes.len(), 65);
        let jwk = Jwk {
            kty: "EC".to_string(),
            kid: Some(kid.to_string()),
            alg: Some("ES256".to_string()),
            use_: Some("sig".to_string()),
            n: None,
            e: None,
            x: Some(b64(&pub_bytes[1..33])),
            y: Some(b64(&pub_bytes[33..65])),
            crv: Some("P-256".to_string()),
            k: None,
        };
        (kp, jwk)
    }

    pub(crate) fn es256_token(
        kp: &Arc<dyn rustls::sign::SigningKey>,
        kid: Option<&str>,
        claims: &str,
    ) -> String {
        let input = signing_input("ES256", kid, claims);
        let signer = kp
            .choose_scheme(&[rustls::SignatureScheme::ECDSA_NISTP256_SHA256])
            .unwrap();
        let asn1_sig = signer.sign(input.as_bytes()).unwrap();
        let fixed = asn1_ecdsa_to_fixed(&asn1_sig, 32);
        format!("{input}.{}", b64(&fixed))
    }

    pub(crate) fn rsa_fixture_pair(kid: &str) -> (Arc<dyn rustls::sign::SigningKey>, Jwk) {
        use rustls::pki_types::pem::PemObject;
        use rustls::pki_types::PrivateKeyDer;
        let pem_path = format!(
            "{}/tests/fixtures/tls/server-rsa.pkcs1.pem",
            env!("CARGO_MANIFEST_DIR")
        );
        let pem = std::fs::read(&pem_path).unwrap();
        let key_der = PrivateKeyDer::from_pem_slice(&pem).unwrap();
        let kp = rustls::crypto::ring::sign::any_supported_type(&key_der).unwrap();
        let spki = kp.public_key().unwrap();
        let pkcs1_pub = spki_bit_string_payload(spki.as_ref());
        let (n, e) = parse_rsa_pubkey_der(pkcs1_pub);
        let jwk = Jwk {
            kty: "RSA".to_string(),
            kid: Some(kid.to_string()),
            alg: None,
            use_: Some("sig".to_string()),
            n: Some(b64(&n)),
            e: Some(b64(&e)),
            x: None,
            y: None,
            crv: None,
            k: None,
        };
        (kp, jwk)
    }

    fn parse_rsa_pubkey_der(der: &[u8]) -> (Vec<u8>, Vec<u8>) {
        let (0x30, seq, _) = read_der_tlv(der) else {
            panic!("invalid RSA public key DER")
        };
        let (0x02, n_raw, rest) = read_der_tlv(seq) else {
            panic!("invalid RSA n")
        };
        let (0x02, e_raw, _) = read_der_tlv(rest) else {
            panic!("invalid RSA e")
        };
        (
            strip_leading_zeros(n_raw.to_vec()),
            strip_leading_zeros(e_raw.to_vec()),
        )
    }

    pub(crate) fn rsa_token(
        alg: &str,
        kp: &Arc<dyn rustls::sign::SigningKey>,
        kid: Option<&str>,
        claims: &str,
    ) -> String {
        let input = signing_input(alg, kid, claims);
        let scheme = match alg {
            "RS256" => rustls::SignatureScheme::RSA_PKCS1_SHA256,
            "RS384" => rustls::SignatureScheme::RSA_PKCS1_SHA384,
            "RS512" => rustls::SignatureScheme::RSA_PKCS1_SHA512,
            "PS256" => rustls::SignatureScheme::RSA_PSS_SHA256,
            "PS384" => rustls::SignatureScheme::RSA_PSS_SHA384,
            "PS512" => rustls::SignatureScheme::RSA_PSS_SHA512,
            other => panic!("unsupported RSA alg {other}"),
        };
        let signer = kp.choose_scheme(&[scheme]).unwrap();
        let sig = signer.sign(input.as_bytes()).unwrap();
        format!("{input}.{}", b64(&sig))
    }

    pub(crate) fn claims(extra: &str) -> String {
        let sep = if extra.is_empty() { "" } else { "," };
        format!(r#"{{"sub":"alice","exp":9999999999{sep}{extra}}}"#)
    }
}

#[cfg(test)]
mod tests {
    use super::test_keys::*;
    use super::*;

    #[test]
    fn static_keys_need_no_jwks_refresh() {
        let validator = JwtValidator::new(JwtConfig::default());
        assert!(!validator.needs_refresh());
    }

    #[test]
    fn verifies_hs256_rs256_ps256_es256_eddsa_and_prevents_key_confusion() {
        let secret = b"0123456789abcdef0123456789abcdef";
        let cfg = JwtConfig {
            allowed_algorithms: vec![
                "HS256".into(),
                "RS256".into(),
                "PS256".into(),
                "ES256".into(),
                "EdDSA".into(),
            ],
            ..Default::default()
        };
        let validator = JwtValidator::new(cfg.clone());
        validator.set_hmac_secret(Some("h1".into()), secret);
        let hs = hs_token("HS256", secret, Some("h1"), &claims(""));
        assert_eq!(validator.validate(&hs).unwrap().sub, "alice");

        let (rsa_kp, rsa_jwk) = rsa_fixture_pair("r1");
        let (ec_kp, ec_jwk) = es256_pair("e1");
        let (ed_kp, ed_jwk) = ed25519_pair("d1");
        let validator = JwtValidator::new(cfg);
        validator
            .load_jwks(&Jwks {
                keys: vec![rsa_jwk.clone(), ec_jwk, ed_jwk],
            })
            .unwrap();

        let rs = rsa_token("RS256", &rsa_kp, Some("r1"), &claims(""));
        let ps = rsa_token("PS256", &rsa_kp, Some("r1"), &claims(""));
        let es = es256_token(&ec_kp, Some("e1"), &claims(""));
        let ed = ed_token(&ed_kp, Some("d1"), &claims(""));
        assert_eq!(validator.validate(&rs).unwrap().sub, "alice");
        assert_eq!(validator.validate(&ps).unwrap().sub, "alice");
        assert_eq!(validator.validate(&es).unwrap().sub, "alice");
        assert_eq!(validator.validate(&ed).unwrap().sub, "alice");

        // Algorithm confusion: signing HS256 with the RSA modulus bytes MUST fail.
        let confused = hs_token(
            "HS256",
            &base64_decode_url_safe(rsa_jwk.n.as_deref().unwrap()).unwrap(),
            Some("r1"),
            &claims(""),
        );
        assert!(matches!(
            validator.validate(&confused),
            Err(JwtError::KeyNotFound(_))
        ));

        // alg: "none" and critical header must fail.
        let none_tok = format!(
            "{}.{}.sig",
            b64(br#"{"alg":"none"}"#),
            b64(claims("").as_bytes())
        );
        assert!(matches!(
            validator.validate(&none_tok),
            Err(JwtError::UnsupportedAlgorithm(_))
        ));
        let crit_tok = format!(
            "{}.{}.{}",
            b64(br#"{"alg":"HS256","crit":["exp"]}"#),
            b64(claims("").as_bytes()),
            b64(&[1, 2, 3])
        );
        assert!(matches!(
            validator.validate(&crit_tok),
            Err(JwtError::DecodeFailed(_))
        ));
    }

    #[test]
    fn semver_claims_aud_string_or_array_and_raw_iss_iat_presence() {
        let secret = b"0123456789abcdef0123456789abcdef";
        let mut cfg = JwtConfig::default()
            .with_issuer("https://idp.example")
            .with_audience("helios-api");
        cfg.allowed_algorithms = vec!["HS256".into()];
        let validator = JwtValidator::new(cfg).with_max_age(Some(Duration::from_secs(300)));
        validator.set_hmac_secret(None, secret);

        // Missing iss when allowed_issuers is non-empty -> InvalidIssuer.
        let no_iss = hs_token(
            "HS256",
            secret,
            None,
            &claims(r#""aud":"helios-api","iat":9999999990"#),
        );
        assert!(matches!(
            validator.validate(&no_iss),
            Err(JwtError::InvalidIssuer)
        ));

        // Missing iat when max_age is set -> DecodeFailed (even though JwtClaims.iat defaults to 0).
        let now = chrono::Utc::now().timestamp();
        let no_iat = hs_token(
            "HS256",
            secret,
            None,
            &format!(
                r#"{{"sub":"alice","exp":{},"iss":"https://idp.example","aud":"helios-api"}}"#,
                now + 300
            ),
        );
        assert!(matches!(
            validator.validate(&no_iat),
            Err(JwtError::DecodeFailed(_))
        ));

        // Single-string "aud" deserializes into Some(vec!["helios-api"]).
        let single_aud = hs_token(
            "HS256",
            secret,
            None,
            &format!(
                r#"{{"sub":"alice","exp":{},"iat":{now},"iss":"https://idp.example","aud":"helios-api"}}"#,
                now + 300
            ),
        );
        let parsed = validator.validate(&single_aud).unwrap();
        assert_eq!(parsed.aud, Some(vec!["helios-api".to_string()]));

        // Array "aud" also works.
        let array_aud = hs_token(
            "HS256",
            secret,
            None,
            &format!(
                r#"{{"sub":"alice","exp":{},"iat":{now},"iss":"https://idp.example","aud":["other","helios-api"]}}"#,
                now + 300
            ),
        );
        let parsed_arr = validator.validate(&array_aud).unwrap();
        assert_eq!(
            parsed_arr.aud,
            Some(vec!["other".to_string(), "helios-api".to_string()])
        );
    }
}
