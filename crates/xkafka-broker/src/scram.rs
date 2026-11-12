//! SCRAM-SHA-256 server side (RFC 5802), the subset Kafka wires: no
//! channel binding (`gs2 = "n,,"`), printable nonces, one auth round of
//! two SASL_AUTHENTICATE exchanges.
//!
//! The server stores only `{iterations, salt, stored_key, server_key}` —
//! never the password nor the SaltedPassword — so a leaked credential
//! file cannot impersonate the client elsewhere (server_key exists to
//! keep that property: a malicious server holding stored_key still
//! cannot derive client signatures).

use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

type HmacSha256 = Hmac<Sha256>;

/// What the credential file carries per user.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScramCredential {
    pub iterations: u32,
    pub salt: Vec<u8>,
    pub stored_key: [u8; 32],
    pub server_key: [u8; 32],
}

/// SaltedPassword = PBKDF2-HMAC-SHA256(password, salt, iterations).
pub fn salted_password(password: &[u8], salt: &[u8], iterations: u32) -> [u8; 32] {
    let mut out = [0u8; 32];
    pbkdf2::pbkdf2::<HmacSha256>(password, salt, iterations, &mut out)
        .expect("32 bytes is a valid HMAC-SHA256 length");
    out
}

/// Derive the stored pair for a password (credential-file generator).
pub fn credential_for(password: &[u8], salt: &[u8], iterations: u32) -> ScramCredential {
    let salted = salted_password(password, salt, iterations);
    let client_key = hmac_bytes(&salted, b"Client Key");
    let mut stored_key = [0u8; 32];
    stored_key.copy_from_slice(&client_key);
    let stored_key = Sha256::digest(stored_key).into();
    let server_key = hmac_bytes(&salted, b"Server Key");
    ScramCredential { iterations, salt: salt.to_vec(), stored_key, server_key }
}

/// Decoy credential for unknown users (anti-enumeration). The first
/// exchange must succeed with the same shape as a real one — same fields,
/// same iterations — or an attacker can enumerate valid usernames from
/// response differences. The salt is HMAC(process secret, username):
/// stable within the process, useless for precomputation across
/// restarts. No password can ever match the random stored key, so the
/// second exchange always fails.
pub fn decoy_credential(username: &str) -> ScramCredential {
    use std::sync::OnceLock;
    static PROCESS_SECRET: OnceLock<[u8; 32]> = OnceLock::new();
    let secret = *PROCESS_SECRET.get_or_init(|| {
        // Cheap entropy mix (same source as fresh_nonce): wall-clock
        // nanos and the pid. The bar is "an attacker cannot predict it
        // from outside", not cryptographic strength.
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        let pid = std::process::id() as u64;
        let mut state = nanos ^ pid.rotate_left(32);
        let mut out = [0u8; 32];
        for chunk in out.chunks_mut(8) {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            chunk.copy_from_slice(&(state >> 33).to_le_bytes());
        }
        out
    });
    let salt = hmac_bytes(&secret, username.as_bytes()).to_vec();
    let stored_key = hmac_bytes(&salt, b"xkafka decoy stored");
    let server_key = hmac_bytes(&salt, b"xkafka decoy server");
    ScramCredential { iterations: 4096, salt, stored_key, server_key }
}

fn hmac_bytes(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut mac = HmacSha256::new_from_slice(key).expect("any key length works for HMAC");
    mac.update(data);
    mac.finalize().into_bytes().into()
}

fn xor(a: &[u8], b: &[u8]) -> Vec<u8> {
    a.iter().zip(b).map(|(x, y)| x ^ y).collect()
}

/// Per-connection SCRAM state. `client_first` advances to server-first;
/// `client_final` verifies and yields server-final.
pub struct ScramServer {
    credential: ScramCredential,
    username: String,
    client_first_bare: String,
    server_first: String,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ScramError {
    /// Malformed message (protocol garbage).
    Malformed,
    /// Well-formed but wrong (bad proof, wrong nonce, wrong channel
    /// binding). The connection must fail authentication.
    Failed,
}

impl ScramServer {
    /// Consume `n,,n=user,r=cnonce`; emit `r=cnonce+snonce,s=..,i=..`.
    pub fn client_first(
        credential: &ScramCredential,
        payload: &[u8],
        server_nonce: &str,
    ) -> Result<(Self, Vec<u8>), ScramError> {
        let text = std::str::from_utf8(payload).map_err(|_| ScramError::Malformed)?;
        // gs2 header "n,," (no authzid, no channel binding); attributes are
        // comma-separated after it: n=user,r=cnonce.
        let bare = text.strip_prefix("n,,").ok_or(ScramError::Malformed)?;
        let mut username = None;
        let mut cnonce = None;
        for attribute in bare.split(',') {
            if let Some(user) = attribute.strip_prefix("n=") {
                username = Some(user);
            } else if let Some(nonce) = attribute.strip_prefix("r=") {
                cnonce = Some(nonce);
            }
        }
        let (username, cnonce) = (username.ok_or(ScramError::Malformed)?, cnonce.ok_or(ScramError::Malformed)?);
        if username.is_empty() || cnonce.is_empty() {
            return Err(ScramError::Malformed);
        }
        let server_first = format!(
            "r={cnonce}{server_nonce},s={},i={}",
            base64_encode(&credential.salt),
            credential.iterations
        );
        Ok((
            Self {
                credential: credential.clone(),
                username: username.to_string(),
                client_first_bare: bare.to_string(),
                server_first: server_first.clone(),
            },
            server_first.into_bytes(),
        ))
    }

    /// Consume `c=biws,r=combined,p=proof`; verify; emit `v=signature`.
    pub fn client_final(&self, payload: &[u8]) -> Result<(String, Vec<u8>), ScramError> {
        let text = std::str::from_utf8(payload).map_err(|_| ScramError::Malformed)?;
        // "c=biws,r=combined,p=proof" — c=biws is base64("n,,"): no channel
        // binding, matching the gs2 header we pinned in client_first.
        let (without_proof, proof_b64) = text.rsplit_once(",p=").ok_or(ScramError::Malformed)?;
        let mut attributes = without_proof.split(',');
        let c_attr = attributes.next().ok_or(ScramError::Malformed)?;
        if c_attr != "c=biws" {
            return Err(ScramError::Failed);
        }
        let r_attr = attributes.next().ok_or(ScramError::Malformed)?;
        let combined = r_attr.strip_prefix("r=").ok_or(ScramError::Malformed)?;
        // The client must echo our combined nonce exactly.
        let expected_nonce: String = self
            .server_first
            .split(',')
            .next()
            .and_then(|attr| attr.strip_prefix("r="))
            .unwrap_or("")
            .to_string();
        if combined != expected_nonce {
            return Err(ScramError::Failed);
        }
        let proof = base64_decode(proof_b64).ok_or(ScramError::Malformed)?;
        let auth_message = format!(
            "{},{},{}",
            self.client_first_bare, self.server_first, without_proof
        );
        let client_signature = hmac_bytes(&self.credential.stored_key, auth_message.as_bytes());
        let client_key = xor(&proof, &client_signature);
        let hashed = Sha256::digest(&client_key);
        if hashed.as_slice() != self.credential.stored_key {
            return Err(ScramError::Failed);
        }
        let server_signature = hmac_bytes(&self.credential.server_key, auth_message.as_bytes());
        Ok((
            self.username.clone(),
            format!("v={}", base64_encode(&server_signature)).into_bytes(),
        ))
    }
}

/// RFC 4648 standard base64 (with padding), no external crate.
pub fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = *chunk.get(1).unwrap_or(&0) as u32;
        let b2 = *chunk.get(2).unwrap_or(&0) as u32;
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[(triple >> 18) as usize & 63] as char);
        out.push(TABLE[(triple >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 { TABLE[(triple >> 6) as usize & 63] as char } else { '=' });
        out.push(if chunk.len() > 2 { TABLE[triple as usize & 63] as char } else { '=' });
    }
    out
}

/// Returns None on any non-base64 character or bad padding.
pub fn base64_decode(input: &str) -> Option<Vec<u8>> {
    fn value(byte: u8) -> Option<u32> {
        match byte {
            b'A'..=b'Z' => Some((byte - b'A') as u32),
            b'a'..=b'z' => Some((byte - b'a') as u32 + 26),
            b'0'..=b'9' => Some((byte - b'0') as u32 + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    }
    let bytes: Vec<u8> = input.bytes().collect();
    if bytes.len() % 4 != 0 {
        return None;
    }
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    for chunk in bytes.chunks(4) {
        // Significant (non '=') characters in this block; padding is only
        // legal at the tail and 2+ significant chars are required per block.
        let significant = chunk.iter().take_while(|byte| **byte != b'=').count();
        let pad = 4 - significant;
        if pad > 2 || chunk[significant..].iter().any(|byte| *byte != b'=') {
            return None;
        }
        let mut triple = 0u32;
        for byte in &chunk[..significant] {
            triple = (triple << 6) | value(*byte)?;
        }
        triple <<= 6 * pad;
        out.push((triple >> 16) as u8);
        if significant >= 3 {
            out.push((triple >> 8) as u8);
        }
        if significant >= 4 {
            out.push(triple as u8);
        }
    }
    Some(out)
}

/// Parse one credential-file line: `user:iterations:salt_b64:stored_key_b64:server_key_b64`.
pub fn parse_credential_line(line: &str) -> Option<(String, ScramCredential)> {
    let mut parts = line.trim().split(':');
    let user = parts.next()?.to_string();
    let iterations: u32 = parts.next()?.parse().ok()?;
    let salt = base64_decode(parts.next()?)?;
    let mut stored_key = [0u8; 32];
    stored_key.copy_from_slice(&base64_decode(parts.next()?)?);
    let mut server_key = [0u8; 32];
    server_key.copy_from_slice(&base64_decode(parts.next()?)?);
    if parts.next().is_some() {
        return None;
    }
    Some((user, ScramCredential { iterations, salt, stored_key, server_key }))
}

/// A printable nonce from time + counter mixing — good enough for
/// challenge uniqueness (not a CSPRNG dependency).
pub fn fresh_nonce() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos() as u64)
        .unwrap_or(0);
    let count = COUNTER.fetch_add(1, Ordering::Relaxed);
    let mixed = nanos ^ (count.wrapping_mul(0x9e3779b97f4a7c15));
    base64_encode(&mixed.to_le_bytes())
        .trim_end_matches('=')
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn credential() -> ScramCredential {
        credential_for(b"pencil", b"saltCHANGED", 4096)
    }

    #[test]
    fn scram_roundtrip_self_consistent() {
        let credential = credential();
        let cnonce = "fyko+d2lbbFgONRv9qkxdawL";
        let client_first = format!("n,,n=alice,r={cnonce}");
        let (server, server_first) =
            ScramServer::client_first(&credential, client_first.as_bytes(), "3rfcNHYJY1ZVvWVs7j")
                .expect("client first parses");
        let server_first = String::from_utf8(server_first).unwrap();
        // Client side: derive proof from the password.
        let combined_nonce = server_first.split(',').next().unwrap().strip_prefix("r=").unwrap();
        let salt_b64 = server_first.split(',').nth(1).unwrap().strip_prefix("s=").unwrap();
        let iterations: u32 = server_first.split(',').nth(2).unwrap().strip_prefix("i=").unwrap().parse().unwrap();
        let salted = salted_password(b"pencil", &base64_decode(salt_b64).unwrap(), iterations);
        let client_key = hmac_bytes(&salted, b"Client Key");
        let final_without_proof = format!("c=biws,r={combined_nonce}");
        let auth_message = format!("{},{},{}", &client_first[3..], server_first, final_without_proof);
        let client_signature = hmac_bytes(&Sha256::digest(client_key), auth_message.as_bytes());
        let proof = xor(&client_key, &client_signature);
        let client_final = format!("{final_without_proof},p={}", base64_encode(&proof));
        let (username, server_final) = server.client_final(client_final.as_bytes()).expect("proof verifies");
        assert_eq!(username, "alice");
        // The client checks the server signature the same way.
        let server_signature = hmac_bytes(&hmac_bytes(&salted, b"Server Key"), auth_message.as_bytes());
        assert_eq!(
            String::from_utf8(server_final).unwrap(),
            format!("v={}", base64_encode(&server_signature))
        );
    }

    #[test]
    fn flipped_proof_bit_fails_authentication() {
        let credential = credential();
        let (server, server_first) =
            ScramServer::client_first(&credential, b"n,,n=alice,r=abc", "xyz").unwrap();
        let server_first = String::from_utf8(server_first).unwrap();
        let combined = server_first.split(',').next().unwrap().strip_prefix("r=").unwrap();
        let final_without_proof = format!("c=biws,r={combined}");
        let auth_message = format!("n=alice,r=abc,{server_first},{final_without_proof}");
        let salted = salted_password(b"pencil", b"saltCHANGED", 4096);
        let client_key = hmac_bytes(&salted, b"Client Key");
        let client_signature = hmac_bytes(&Sha256::digest(client_key), auth_message.as_bytes());
        let mut proof = xor(&client_key, &client_signature);
        proof[0] ^= 1;
        let client_final = format!("{final_without_proof},p={}", base64_encode(&proof));
        assert_eq!(server.client_final(client_final.as_bytes()), Err(ScramError::Failed));
    }

    #[test]
    fn wrong_password_fails_and_wrong_nonce_fails() {
        let credential = credential();
        let (server, server_first) =
            ScramServer::client_first(&credential, b"n,,n=alice,r=abc", "xyz").unwrap();
        let server_first = String::from_utf8(server_first).unwrap();
        let combined = server_first.split(',').next().unwrap().strip_prefix("r=").unwrap();
        // Proof derived from the WRONG password.
        let final_without_proof = format!("c=biws,r={combined}");
        let auth_message = format!("n=alice,r=abc,{server_first},{final_without_proof}");
        let salted = salted_password(b"penril", b"saltCHANGED", 4096);
        let client_key = hmac_bytes(&salted, b"Client Key");
        let client_signature = hmac_bytes(&Sha256::digest(client_key), auth_message.as_bytes());
        let proof = xor(&client_key, &client_signature);
        let client_final = format!("{final_without_proof},p={}", base64_encode(&proof));
        assert_eq!(server.client_final(client_final.as_bytes()), Err(ScramError::Failed));

        // Nonce mismatch: echo only the client nonce.
        let (server, _) = ScramServer::client_first(&credential, b"n,,n=alice,r=abc", "xyz").unwrap();
        assert_eq!(
            server.client_final(format!("c=biws,r=abc,p={}", base64_encode(&[0u8; 32])).as_bytes()),
            Err(ScramError::Failed)
        );
    }

    #[test]
    fn decoy_first_round_matches_real_shape() {
        let decoy = decoy_credential("mallory");
        assert_eq!(decoy.iterations, 4096);
        let client_first = b"n,,n=mallory,r=abc123";
        let (_session, server_first) =
            ScramServer::client_first(&decoy, client_first, "snonce").unwrap();
        let text = std::str::from_utf8(&server_first).unwrap();
        assert!(text.starts_with("r=abc123snonce,s="), "shape must match a real server-first");
        assert!(text.ends_with(",i=4096"));
    }

    #[test]
    fn decoy_second_round_always_fails() {
        // The attacker picks any password; no proof can match a random
        // stored key.
        let decoy = decoy_credential("mallory");
        let client_first = b"n,,n=mallory,r=abc123";
        let (session, server_first) =
            ScramServer::client_first(&decoy, client_first, "snonce").unwrap();
        let server_first = String::from_utf8(server_first).unwrap();
        let salted = salted_password(b"any guess", &decoy.salt, decoy.iterations);
        let client_key = hmac_bytes(&salted, b"Client Key");
        let client_signature = hmac_bytes(&Sha256::digest(client_key),
            format!("n=mallory,r=abc123,{server_first},c=biws,r=abc123snonce").as_bytes());
        let proof: String = base64_encode(
            &client_key.iter().zip(client_signature).map(|(k, s)| k ^ s).collect::<Vec<u8>>(),
        );
        let client_final = format!("c=biws,r=abc123snonce,p={proof}");
        assert_eq!(session.client_final(client_final.as_bytes()), Err(ScramError::Failed));
    }

    #[test]
    fn decoy_salt_is_stable_and_user_distinct() {
        // Stable within the process (or the two exchanges disagree).
        assert_eq!(decoy_credential("alice").salt, decoy_credential("alice").salt);
        // Distinct per user (or one user's salt leaks another's shape).
        assert_ne!(decoy_credential("alice").salt, decoy_credential("bob").salt);
        assert_ne!(decoy_credential("alice").salt, b"unit-salt".to_vec());
    }

    #[test]
    fn credential_line_roundtrip() {
        let credential = credential_for(b"secret", b"nacl", 8192);
        let line = format!(
            "carol:{}:{}:{}:{}",
            credential.iterations,
            base64_encode(&credential.salt),
            base64_encode(&credential.stored_key),
            base64_encode(&credential.server_key)
        );
        let (user, parsed) = parse_credential_line(&line).unwrap();
        assert_eq!(user, "carol");
        assert_eq!(parsed, credential);
        assert!(parse_credential_line("garbage").is_none());
        assert!(parse_credential_line("u:1:AAAA").is_none());
    }

    #[test]
    fn base64_known_vectors() {
        assert_eq!(base64_encode(b""), "");
        assert_eq!(base64_encode(b"f"), "Zg==");
        assert_eq!(base64_encode(b"fo"), "Zm8=");
        assert_eq!(base64_encode(b"foo"), "Zm9v");
        assert_eq!(base64_encode(b"foob"), "Zm9vYg==");
        assert_eq!(base64_encode(b"fooba"), "Zm9vYmE=");
        assert_eq!(base64_encode(b"foobar"), "Zm9vYmFy");
        for original in [&b""[..], b"x", b"xy", b"xyz", b"this is a longer sentence."] {
            assert_eq!(base64_decode(&base64_encode(original)).unwrap(), original);
        }
        assert!(base64_decode("!!!!").is_none());
    }
}
