//! Zero-dependency ASN.1 DER reader for X.509 v3 leaf certificates.
//!
//! Used in two places:
//! 1. Client-certificate authentication (`[auth] mode = "cert"`), **after**
//!    `rustls`'s `WebPkiClientVerifier` has cryptographically verified the
//!    certificate chain, validity period, key usage, and CA trust anchor.
//! 2. Offline pre-flight validation (`heliosdb-proxy check`, `D4`), inspecting
//!    configured PEM certificates and verifying `notBefore <= now <= notAfter`
//!    (`UTCTime` + `GeneralizedTime`) without adding external X.509 crates.

use chrono::{TimeZone, Utc};

const TAG_BOOLEAN: u8 = 0x01;
const TAG_INTEGER: u8 = 0x02;
const TAG_BIT_STRING: u8 = 0x03;
const TAG_OCTET_STRING: u8 = 0x04;
const TAG_OID: u8 = 0x06;
const TAG_UTF8_STRING: u8 = 0x0C;
const TAG_PRINTABLE_STRING: u8 = 0x13;
const TAG_TELETEX_STRING: u8 = 0x14;
const TAG_IA5_STRING: u8 = 0x16;
const TAG_UTC_TIME: u8 = 0x17;
const TAG_GENERALIZED_TIME: u8 = 0x18;
const TAG_UNIVERSAL_STRING: u8 = 0x1C;
const TAG_BMP_STRING: u8 = 0x1E;
const TAG_SEQUENCE: u8 = 0x30;
const TAG_SET: u8 = 0x31;

const TAG_CTX_EXPLICIT_0: u8 = 0xA0; // TBSCertificate.version
const TAG_CTX_IMPLICIT_1: u8 = 0x81; // TBSCertificate.issuerUniqueID / GeneralName.rfc822Name
const TAG_CTX_IMPLICIT_2: u8 = 0x82; // TBSCertificate.subjectUniqueID / GeneralName.dNSName
const TAG_CTX_EXPLICIT_3: u8 = 0xA3; // TBSCertificate.extensions

/// OID `2.5.4.3` (`id-at-commonName`).
const OID_COMMON_NAME: &[u8] = &[0x55, 0x04, 0x03];
/// OID `2.5.4.6` (`id-at-countryName`).
const OID_COUNTRY: &[u8] = &[0x55, 0x04, 0x06];
/// OID `2.5.4.7` (`id-at-localityName`).
const OID_LOCALITY: &[u8] = &[0x55, 0x04, 0x07];
/// OID `2.5.4.8` (`id-at-stateOrProvinceName`).
const OID_STATE: &[u8] = &[0x55, 0x04, 0x08];
/// OID `2.5.4.10` (`id-at-organizationName`).
const OID_ORG: &[u8] = &[0x55, 0x04, 0x0A];
/// OID `2.5.4.11` (`id-at-organizationalUnitName`).
const OID_ORG_UNIT: &[u8] = &[0x55, 0x04, 0x0B];
/// OID `2.5.29.17` (`id-ce-subjectAltName`).
const OID_SUBJECT_ALT_NAME: &[u8] = &[0x55, 0x1D, 0x11];

/// Identity attributes extracted from a verified X.509 leaf certificate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedLeafCert {
    /// Subject `CommonName` (`2.5.4.3`) values in RDN order.
    pub common_names: Vec<String>,
    /// `SubjectAltName` `rfc822Name` (`[1]`) values in extension order.
    pub san_emails: Vec<String>,
    /// `SubjectAltName` `dNSName` (`[2]`) values in extension order.
    pub san_dns_names: Vec<String>,
    /// Formatted Subject Distinguished Name summary for audit claims.
    pub subject: String,
    /// Formatted Issuer Distinguished Name summary for audit claims.
    pub issuer: String,
}

/// Validity window (`notBefore` ..= `notAfter`) extracted from an X.509 certificate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct X509Validity {
    /// Inclusive start of certificate validity (Unix epoch seconds, UTC).
    pub not_before_epoch: i64,
    /// Inclusive end of certificate validity (Unix epoch seconds, UTC).
    pub not_after_epoch: i64,
}

/// Bounds-checked cursor over ASN.1 DER bytes.
#[derive(Clone, Copy)]
struct DerReader<'a> {
    rest: &'a [u8],
}

impl<'a> DerReader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { rest: bytes }
    }

    fn is_empty(&self) -> bool {
        self.rest.is_empty()
    }

    fn peek_tag(&self) -> Option<u8> {
        self.rest.first().copied()
    }

    fn read_tlv(&mut self) -> Result<(u8, &'a [u8]), &'static str> {
        let (&tag, after_tag) = self
            .rest
            .split_first()
            .ok_or("unexpected end of X.509 DER input")?;
        let (&first_len, after_first_len) = after_tag
            .split_first()
            .ok_or("truncated ASN.1 DER length")?;

        let (len, value_start) = if first_len & 0x80 == 0 {
            (usize::from(first_len), after_first_len)
        } else {
            let num_octets = usize::from(first_len & 0x7F);
            if num_octets == 0 {
                return Err("indefinite ASN.1 length is forbidden in DER");
            }
            if num_octets > 4 {
                return Err("ASN.1 DER length exceeds 32-bit bound");
            }
            let len_bytes = after_first_len
                .get(..num_octets)
                .ok_or("truncated multi-byte ASN.1 DER length")?;
            if len_bytes[0] == 0 {
                return Err("non-canonical ASN.1 DER length with leading zero");
            }
            let mut acc = 0usize;
            for &b in len_bytes {
                acc = (acc << 8) | usize::from(b);
            }
            if acc < 128 {
                return Err("non-canonical long-form ASN.1 DER length");
            }
            (acc, &after_first_len[num_octets..])
        };

        let value = value_start
            .get(..len)
            .ok_or("ASN.1 DER element length exceeds remaining input")?;
        self.rest = &value_start[len..];
        Ok((tag, value))
    }

    fn expect_tlv(&mut self, expected_tag: u8) -> Result<&'a [u8], &'static str> {
        let (tag, value) = self.read_tlv()?;
        if tag != expected_tag {
            return Err("unexpected ASN.1 DER tag in X.509 certificate");
        }
        Ok(value)
    }
}

struct RawTbs<'a> {
    issuer_der: &'a [u8],
    validity_der: &'a [u8],
    subject_der: &'a [u8],
    tail: DerReader<'a>,
}

fn read_raw_tbs(der: &[u8]) -> Result<RawTbs<'_>, String> {
    let mut outer = DerReader::new(der);
    let cert_body = outer
        .expect_tlv(TAG_SEQUENCE)
        .map_err(|e| format!("client certificate is not valid X.509: {e}"))?;
    if !outer.is_empty() {
        return Err(
            "client certificate is not valid X.509: trailing bytes after Certificate".to_string(),
        );
    }

    let mut cert = DerReader::new(cert_body);
    let tbs_body = cert
        .expect_tlv(TAG_SEQUENCE)
        .map_err(|e| format!("client certificate is not valid X.509: {e}"))?;
    let _sig_alg = cert
        .expect_tlv(TAG_SEQUENCE)
        .map_err(|e| format!("client certificate is not valid X.509: {e}"))?;
    let _sig_val = cert
        .expect_tlv(TAG_BIT_STRING)
        .map_err(|e| format!("client certificate is not valid X.509: {e}"))?;
    if !cert.is_empty() {
        return Err(
            "client certificate is not valid X.509: unexpected trailing field in Certificate"
                .to_string(),
        );
    }

    let mut tbs = DerReader::new(tbs_body);
    if tbs.peek_tag() == Some(TAG_CTX_EXPLICIT_0) {
        let ver_body = tbs
            .expect_tlv(TAG_CTX_EXPLICIT_0)
            .map_err(|e| format!("client certificate is not valid X.509: {e}"))?;
        let mut ver = DerReader::new(ver_body);
        let _ = ver
            .expect_tlv(TAG_INTEGER)
            .map_err(|e| format!("client certificate is not valid X.509: {e}"))?;
        if !ver.is_empty() {
            return Err(
                "client certificate is not valid X.509: malformed version field".to_string(),
            );
        }
    }

    // serialNumber, signature, issuer, validity, subject, subjectPublicKeyInfo
    let _serial = tbs
        .expect_tlv(TAG_INTEGER)
        .map_err(|e| format!("client certificate is not valid X.509: {e}"))?;
    let _tbs_sig = tbs
        .expect_tlv(TAG_SEQUENCE)
        .map_err(|e| format!("client certificate is not valid X.509: {e}"))?;
    let issuer_der = tbs
        .expect_tlv(TAG_SEQUENCE)
        .map_err(|e| format!("client certificate is not valid X.509: {e}"))?;
    let validity_der = tbs
        .expect_tlv(TAG_SEQUENCE)
        .map_err(|e| format!("client certificate is not valid X.509: {e}"))?;
    let subject_der = tbs
        .expect_tlv(TAG_SEQUENCE)
        .map_err(|e| format!("client certificate is not valid X.509: {e}"))?;
    let _spki = tbs
        .expect_tlv(TAG_SEQUENCE)
        .map_err(|e| format!("client certificate is not valid X.509: {e}"))?;

    Ok(RawTbs {
        issuer_der,
        validity_der,
        subject_der,
        tail: tbs,
    })
}

/// Parse a DER-encoded X.509 leaf certificate into [`ParsedLeafCert`].
pub fn parse_x509_leaf(der: &[u8]) -> Result<ParsedLeafCert, String> {
    let raw = read_raw_tbs(der)?;
    let (_, issuer) = parse_x509_name(raw.issuer_der)
        .map_err(|e| format!("client certificate issuer is invalid: {e}"))?;
    let (common_names, subject) = parse_x509_name(raw.subject_der)
        .map_err(|e| format!("client certificate subject is invalid: {e}"))?;

    let mut san_emails = Vec::new();
    let mut san_dns_names = Vec::new();
    let mut saw_extensions = false;
    let mut tbs = raw.tail;

    while !tbs.is_empty() {
        let (tag, body) = tbs
            .read_tlv()
            .map_err(|e| format!("client certificate extensions are invalid: {e}"))?;
        match tag {
            TAG_CTX_IMPLICIT_1 | TAG_CTX_IMPLICIT_2 if !saw_extensions => {}
            TAG_CTX_EXPLICIT_3 if !saw_extensions => {
                saw_extensions = true;
                parse_extensions(body, &mut san_emails, &mut san_dns_names)?;
            }
            _ => {
                return Err(
                    "client certificate is not valid X.509: unexpected field in TBSCertificate"
                        .to_string(),
                );
            }
        }
    }

    Ok(ParsedLeafCert {
        common_names,
        san_emails,
        san_dns_names,
        subject,
        issuer,
    })
}

/// Extract the RFC 5280 `Validity` (`notBefore`, `notAfter`) timestamps from a
/// DER-encoded X.509 certificate.
pub fn parse_x509_validity(der: &[u8]) -> Result<X509Validity, String> {
    let raw = read_raw_tbs(der)?;
    let mut val = DerReader::new(raw.validity_der);
    let (nb_tag, nb_bytes) = val
        .read_tlv()
        .map_err(|e| format!("X.509 Validity notBefore is invalid: {e}"))?;
    let (na_tag, na_bytes) = val
        .read_tlv()
        .map_err(|e| format!("X.509 Validity notAfter is invalid: {e}"))?;
    if !val.is_empty() {
        return Err("X.509 Validity contains trailing bytes".to_string());
    }
    let not_before_epoch = parse_asn1_time(nb_tag, nb_bytes)
        .map_err(|e| format!("X.509 notBefore is invalid: {e}"))?;
    let not_after_epoch =
        parse_asn1_time(na_tag, na_bytes).map_err(|e| format!("X.509 notAfter is invalid: {e}"))?;
    if not_after_epoch < not_before_epoch {
        return Err(format!(
            "X.509 Validity has notAfter ({not_after_epoch}) earlier than notBefore ({not_before_epoch})"
        ));
    }
    Ok(X509Validity {
        not_before_epoch,
        not_after_epoch,
    })
}

/// Verify that `der`'s X.509 `Validity` window covers the current UTC clock.
#[cfg(feature = "auth-proxy")]
pub fn check_x509_validity(der: &[u8]) -> Result<X509Validity, String> {
    check_x509_validity_at(der, Utc::now().timestamp())
}

/// Verify that `der`'s X.509 `Validity` window covers `now_epoch` (Unix seconds UTC).
pub fn check_x509_validity_at(der: &[u8], now_epoch: i64) -> Result<X509Validity, String> {
    let v = parse_x509_validity(der)?;
    if now_epoch < v.not_before_epoch {
        let nb = Utc
            .timestamp_opt(v.not_before_epoch, 0)
            .single()
            .map(|dt| dt.to_rfc3339())
            .unwrap_or_else(|| v.not_before_epoch.to_string());
        return Err(format!("certificate is not yet valid (notBefore = {nb})"));
    }
    if now_epoch > v.not_after_epoch {
        let na = Utc
            .timestamp_opt(v.not_after_epoch, 0)
            .single()
            .map(|dt| dt.to_rfc3339())
            .unwrap_or_else(|| v.not_after_epoch.to_string());
        return Err(format!("certificate has expired (notAfter = {na})"));
    }
    Ok(v)
}

fn parse_asn1_time(tag: u8, bytes: &[u8]) -> Result<i64, &'static str> {
    let s = std::str::from_utf8(bytes).map_err(|_| "non-UTF8 ASN.1 Time")?;
    let core = s.strip_suffix('Z').ok_or("ASN.1 Time must end with 'Z'")?;
    let core = match core.split_once('.') {
        Some((head, frac)) => {
            if frac.is_empty() || !frac.bytes().all(|b| b.is_ascii_digit()) {
                return Err("malformed fractional seconds in ASN.1 Time");
            }
            head
        }
        None => core,
    };
    if !core.bytes().all(|b| b.is_ascii_digit()) {
        return Err("non-digit character in ASN.1 Time");
    }
    let (year, rest) = match tag {
        TAG_UTC_TIME => {
            if core.len() != 10 && core.len() != 12 {
                return Err("UTCTime must be YYMMDDHHMM[SS]Z");
            }
            let yy: i32 = core[0..2].parse().map_err(|_| "invalid year in UTCTime")?;
            let full_year = if yy >= 50 { 1900 + yy } else { 2000 + yy };
            (full_year, &core[2..])
        }
        TAG_GENERALIZED_TIME => {
            if core.len() != 12 && core.len() != 14 {
                return Err("GeneralizedTime must be YYYYMMDDHHMM[SS]Z");
            }
            let yyyy: i32 = core[0..4]
                .parse()
                .map_err(|_| "invalid year in GeneralizedTime")?;
            (yyyy, &core[4..])
        }
        _ => return Err("unsupported ASN.1 Time tag (expected UTCTime or GeneralizedTime)"),
    };
    let month: u32 = rest[0..2].parse().map_err(|_| "invalid month")?;
    let day: u32 = rest[2..4].parse().map_err(|_| "invalid day")?;
    let hour: u32 = rest[4..6].parse().map_err(|_| "invalid hour")?;
    let min: u32 = rest[6..8].parse().map_err(|_| "invalid minute")?;
    let sec: u32 = if rest.len() == 10 {
        rest[8..10].parse().map_err(|_| "invalid second")?
    } else {
        0
    };
    Utc.with_ymd_and_hms(year, month, day, hour, min, sec)
        .single()
        .map(|dt| dt.timestamp())
        .ok_or("out-of-range calendar timestamp in ASN.1 Time")
}

fn parse_x509_name(name_der: &[u8]) -> Result<(Vec<String>, String), &'static str> {
    let mut rdns = DerReader::new(name_der);
    let mut common_names = Vec::new();
    let mut formatted_parts = Vec::new();

    while !rdns.is_empty() {
        let rdn_body = rdns.expect_tlv(TAG_SET)?;
        let mut atvs = DerReader::new(rdn_body);
        if atvs.is_empty() {
            return Err("empty RelativeDistinguishedName SET");
        }
        while !atvs.is_empty() {
            let atv_body = atvs.expect_tlv(TAG_SEQUENCE)?;
            let mut atv = DerReader::new(atv_body);
            let oid = atv.expect_tlv(TAG_OID)?;
            let (val_tag, val_bytes) = atv.read_tlv()?;
            if !atv.is_empty() {
                return Err("trailing bytes in AttributeTypeAndValue");
            }
            if oid == OID_COMMON_NAME {
                let cn = decode_asn1_string(val_tag, val_bytes)?;
                formatted_parts.push(format!("CN={cn}"));
                common_names.push(cn);
            } else if let Some(label) = oid_short_label(oid) {
                if let Ok(val) = decode_asn1_string(val_tag, val_bytes) {
                    formatted_parts.push(format!("{label}={val}"));
                }
            }
        }
    }

    Ok((common_names, formatted_parts.join(", ")))
}

fn oid_short_label(oid: &[u8]) -> Option<&'static str> {
    match oid {
        OID_COUNTRY => Some("C"),
        OID_LOCALITY => Some("L"),
        OID_STATE => Some("ST"),
        OID_ORG => Some("O"),
        OID_ORG_UNIT => Some("OU"),
        _ => None,
    }
}

fn parse_extensions(
    explicit_body: &[u8],
    san_emails: &mut Vec<String>,
    san_dns_names: &mut Vec<String>,
) -> Result<(), String> {
    let mut wrapper = DerReader::new(explicit_body);
    let seq_body = wrapper
        .expect_tlv(TAG_SEQUENCE)
        .map_err(|e| format!("client certificate extensions are invalid: {e}"))?;
    if !wrapper.is_empty() {
        return Err("client certificate extensions contain trailing bytes".to_string());
    }

    let mut exts = DerReader::new(seq_body);
    let mut saw_san = false;
    while !exts.is_empty() {
        let ext_body = exts
            .expect_tlv(TAG_SEQUENCE)
            .map_err(|e| format!("client certificate extension is invalid: {e}"))?;
        let mut ext = DerReader::new(ext_body);
        let oid = ext
            .expect_tlv(TAG_OID)
            .map_err(|e| format!("client certificate extension OID is invalid: {e}"))?;
        if ext.peek_tag() == Some(TAG_BOOLEAN) {
            let _critical = ext
                .expect_tlv(TAG_BOOLEAN)
                .map_err(|e| format!("client certificate extension boolean is invalid: {e}"))?;
        }
        let ext_val = ext
            .expect_tlv(TAG_OCTET_STRING)
            .map_err(|e| format!("client certificate extension value is invalid: {e}"))?;
        if !ext.is_empty() {
            return Err("client certificate extension contains trailing bytes".to_string());
        }

        if oid == OID_SUBJECT_ALT_NAME {
            if saw_san {
                return Err(
                    "client certificate contains duplicate SubjectAltName extensions".to_string(),
                );
            }
            saw_san = true;
            parse_subject_alt_name(ext_val, san_emails, san_dns_names)?;
        }
    }
    Ok(())
}

fn parse_subject_alt_name(
    ext_val: &[u8],
    san_emails: &mut Vec<String>,
    san_dns_names: &mut Vec<String>,
) -> Result<(), String> {
    let mut outer = DerReader::new(ext_val);
    let names_body = outer
        .expect_tlv(TAG_SEQUENCE)
        .map_err(|e| format!("SubjectAltName is not a valid DER SEQUENCE: {e}"))?;
    if !outer.is_empty() {
        return Err("SubjectAltName contains trailing bytes".to_string());
    }

    let mut names = DerReader::new(names_body);
    while !names.is_empty() {
        let (tag, val) = names
            .read_tlv()
            .map_err(|e| format!("SubjectAltName GeneralName is invalid: {e}"))?;
        match tag {
            TAG_CTX_IMPLICIT_1 => {
                let email = decode_ia5_string(val)
                    .map_err(|e| format!("SubjectAltName rfc822Name is invalid: {e}"))?;
                san_emails.push(email);
            }
            TAG_CTX_IMPLICIT_2 => {
                let dns = decode_ia5_string(val)
                    .map_err(|e| format!("SubjectAltName dNSName is invalid: {e}"))?;
                san_dns_names.push(dns);
            }
            _ => {}
        }
    }
    Ok(())
}

fn decode_ia5_string(bytes: &[u8]) -> Result<String, &'static str> {
    if !bytes.is_ascii() {
        return Err("IA5String contains non-ASCII byte");
    }
    if bytes.contains(&0) {
        return Err("X.509 string contains embedded NUL byte");
    }
    std::str::from_utf8(bytes)
        .map(str::to_owned)
        .map_err(|_| "invalid UTF-8 in IA5String")
}

fn decode_asn1_string(tag: u8, bytes: &[u8]) -> Result<String, &'static str> {
    let decoded = match tag {
        TAG_UTF8_STRING => std::str::from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|_| "invalid UTF-8 in X.509 UTF8String")?,
        TAG_PRINTABLE_STRING | TAG_IA5_STRING => decode_ia5_string(bytes)?,
        TAG_TELETEX_STRING => bytes.iter().map(|&b| char::from(b)).collect::<String>(),
        TAG_BMP_STRING => {
            if bytes.len() % 2 != 0 {
                return Err("odd byte length in X.509 BMPString");
            }
            let units: Vec<u16> = bytes
                .chunks_exact(2)
                .map(|c| u16::from_be_bytes([c[0], c[1]]))
                .collect();
            String::from_utf16(&units).map_err(|_| "invalid UTF-16BE in X.509 BMPString")?
        }
        TAG_UNIVERSAL_STRING => {
            if bytes.len() % 4 != 0 {
                return Err("non-multiple-of-4 byte length in X.509 UniversalString");
            }
            let mut out = String::with_capacity(bytes.len() / 4);
            for c in bytes.chunks_exact(4) {
                let code = u32::from_be_bytes([c[0], c[1], c[2], c[3]]);
                let ch = char::from_u32(code).ok_or("invalid scalar in X.509 UniversalString")?;
                out.push(ch);
            }
            out
        }
        _ => return Err("unsupported ASN.1 string tag in X.509 Name"),
    };
    if decoded.contains('\0') {
        return Err("X.509 string contains embedded NUL byte");
    }
    Ok(decoded)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::CertificateDer;

    fn load_fixture_der(name: &str) -> Vec<u8> {
        let path = format!("{}/tests/fixtures/tls/{name}", env!("CARGO_MANIFEST_DIR"));
        let pem = std::fs::read(&path).unwrap();
        CertificateDer::from_pem_slice(&pem)
            .unwrap()
            .as_ref()
            .to_vec()
    }

    #[test]
    fn parses_alice_client_certificate_cn_and_sans() {
        let parsed = parse_x509_leaf(&load_fixture_der("client-alice.pem")).unwrap();
        assert_eq!(parsed.common_names, vec!["alice"]);
        assert_eq!(parsed.san_emails, vec!["alice@example.com"]);
        assert_eq!(parsed.san_dns_names, vec!["alice.clients.example"]);
        assert_eq!(parsed.subject, "CN=alice");
        assert_eq!(parsed.issuer, "CN=heliosproxy-test-client-ca");
    }

    #[test]
    fn parses_multi_san_client_certificate() {
        let parsed = parse_x509_leaf(&load_fixture_der("client-multi.pem")).unwrap();
        assert_eq!(parsed.common_names, vec!["bob"]);
        assert_eq!(
            parsed.san_emails,
            vec!["bob@example.com", "bob@corp.example"]
        );
        assert!(parsed.san_dns_names.is_empty());
    }

    #[test]
    fn parses_server_ec_and_rsa_certificates_and_validity() {
        let ec_der = load_fixture_der("server-ec.pem");
        let ec = parse_x509_leaf(&ec_der).unwrap();
        assert_eq!(ec.common_names, vec!["localhost"]);
        assert_eq!(ec.san_dns_names, vec!["localhost"]);
        assert!(ec.san_emails.is_empty());

        let validity = parse_x509_validity(&ec_der).unwrap();
        assert!(validity.not_after_epoch > validity.not_before_epoch);
        assert!(check_x509_validity_at(&ec_der, validity.not_before_epoch + 60).is_ok());
        assert!(
            check_x509_validity_at(&ec_der, validity.not_before_epoch - 1)
                .unwrap_err()
                .contains("not yet valid")
        );
        assert!(
            check_x509_validity_at(&ec_der, validity.not_after_epoch + 1)
                .unwrap_err()
                .contains("expired")
        );

        let rsa = parse_x509_leaf(&load_fixture_der("server-rsa.pem")).unwrap();
        assert_eq!(rsa.common_names, vec!["localhost"]);
        assert_eq!(rsa.san_dns_names, vec!["localhost"]);
    }

    #[test]
    fn rejects_truncated_trailing_and_embedded_nul_inputs() {
        assert!(parse_x509_leaf(b"").is_err());
        assert!(parse_x509_leaf(b"not-der").is_err());

        let mut alice = load_fixture_der("client-alice.pem");
        assert!(parse_x509_leaf(&alice[..alice.len() - 5]).is_err());

        alice.push(0x00);
        assert!(parse_x509_leaf(&alice).is_err());

        assert!(decode_asn1_string(TAG_UTF8_STRING, b"alice\0admin").is_err());
        assert!(decode_ia5_string(b"alice\0@example.com").is_err());
    }
}
