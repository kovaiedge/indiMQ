//! SCRAM-SHA-256 (RFC 5802 / RFC 7677) for MQTT 5 enhanced authentication,
//! and the matching credential format used to store passwords.
//!
//! Stored form (same layout as PostgreSQL):
//! `SCRAM-SHA-256$<iterations>:<salt b64>$<StoredKey b64>:<ServerKey b64>`
//!
//! The server never stores the password or the salted password, only keys
//! derived from it; a leaked ACL file still needs a PBKDF2 brute force per
//! user.

use base64::{engine::general_purpose::STANDARD as B64, Engine};
use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest, Sha256};

pub const METHOD: &str = "SCRAM-SHA-256";
pub const MIN_ITERATIONS: u32 = 4096;

type HmacSha256 = Hmac<Sha256>;

fn hmac(key: &[u8], msg: &[u8]) -> [u8; 32] {
    let mut m = HmacSha256::new_from_slice(key).expect("hmac key");
    m.update(msg);
    m.finalize().into_bytes().into()
}

fn h(b: &[u8]) -> [u8; 32] {
    Sha256::digest(b).into()
}

pub fn random_bytes<const N: usize>() -> [u8; N] {
    let mut b = [0u8; N];
    getrandom::getrandom(&mut b).expect("OS random source");
    b
}

pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScramCred {
    pub iterations: u32,
    pub salt: Vec<u8>,
    pub stored_key: [u8; 32],
    pub server_key: [u8; 32],
}

impl ScramCred {
    pub fn derive(password: &[u8], salt: &[u8], iterations: u32) -> ScramCred {
        let mut salted = [0u8; 32];
        pbkdf2::pbkdf2_hmac::<Sha256>(password, salt, iterations, &mut salted);
        let client_key = hmac(&salted, b"Client Key");
        ScramCred { iterations, salt: salt.to_vec(), stored_key: h(&client_key), server_key: hmac(&salted, b"Server Key") }
    }

    pub fn new(password: &str, iterations: u32) -> ScramCred {
        ScramCred::derive(password.as_bytes(), &random_bytes::<16>(), iterations.max(MIN_ITERATIONS))
    }

    /// Check a plain password (CONNECT username/password).
    pub fn verify_password(&self, password: &[u8]) -> bool {
        let c = ScramCred::derive(password, &self.salt, self.iterations);
        ct_eq(&c.stored_key, &self.stored_key)
    }

    pub fn encode(&self) -> String {
        format!("{METHOD}${}:{}${}:{}", self.iterations, B64.encode(&self.salt), B64.encode(self.stored_key), B64.encode(self.server_key))
    }

    pub fn parse(s: &str) -> Result<ScramCred, String> {
        let bad = || format!("password_hash must look like {METHOD}$<iter>:<salt>$<StoredKey>:<ServerKey>");
        let rest = s.strip_prefix(METHOD).and_then(|r| r.strip_prefix('$')).ok_or_else(bad)?;
        let (a, b) = rest.split_once('$').ok_or_else(bad)?;
        let (iter, salt) = a.split_once(':').ok_or_else(bad)?;
        let (sk, svk) = b.split_once(':').ok_or_else(bad)?;
        let key = |v: &str| -> Result<[u8; 32], String> { B64.decode(v).map_err(|_| bad())?.try_into().map_err(|_| bad()) };
        Ok(ScramCred { iterations: iter.parse().map_err(|_| bad())?, salt: B64.decode(salt).map_err(|_| bad())?, stored_key: key(sk)?, server_key: key(svk)? })
    }
}

/// Server state between server-first and client-final.
pub struct Pending {
    pub username: String,
    client_first_bare: String,
    server_first: String,
    nonce: String,
    gs2_header: String,
    /// `None` for unknown users: the exchange continues with a fake salt
    /// and fails at the end, so user names cannot be probed.
    cred: Option<ScramCred>,
}

fn unescape(name: &str) -> Option<String> {
    // saslname: "=2C" -> ",", "=3D" -> "=", any other '=' is invalid.
    let mut out = String::new();
    let mut it = name.split("=");
    out.push_str(it.next()?);
    for part in it {
        if let Some(r) = part.strip_prefix("2C") {
            out.push(',');
            out.push_str(r);
        } else {
            let r = part.strip_prefix("3D")?;
            out.push('=');
            out.push_str(r);
        }
    }
    Some(out)
}

/// Process client-first-message; returns server-first-message.
pub fn server_first(
    client_first: &[u8],
    lookup: impl Fn(&str) -> Option<ScramCred>,
    fake_key: &[u8; 32],
    fake_iterations: u32,
) -> Result<(String, Pending), &'static str> {
    let msg = std::str::from_utf8(client_first).map_err(|_| "client-first is not UTF-8")?;
    // gs2-header: "n,," or "y,," (no channel binding); "p=" is not supported.
    let (gs2_header, bare) = if let Some(b) = msg.strip_prefix("n,,") {
        ("n,,", b)
    } else if let Some(b) = msg.strip_prefix("y,,") {
        ("y,,", b)
    } else {
        return Err("unsupported GS2 header (channel binding is not supported)");
    };
    let mut user = None;
    let mut cnonce = None;
    for attr in bare.split(',') {
        if let Some(v) = attr.strip_prefix("n=") {
            user = unescape(v);
        } else if let Some(v) = attr.strip_prefix("r=") {
            cnonce = Some(v);
        } else if attr.starts_with("m=") {
            return Err("mandatory extension not supported");
        }
    }
    let (Some(user), Some(cnonce)) = (user, cnonce) else { return Err("client-first needs n= and r=") };
    if cnonce.is_empty() || cnonce.contains(',') {
        return Err("bad client nonce");
    }
    let nonce = format!("{cnonce}{}", B64.encode(random_bytes::<18>()));
    let cred = lookup(&user);
    // Deterministic fake salt for unknown users (no enumeration via salts).
    let (salt, iterations) = match &cred {
        Some(c) => (c.salt.clone(), c.iterations),
        None => (hmac(fake_key, user.as_bytes())[..16].to_vec(), fake_iterations),
    };
    let server_first = format!("r={nonce},s={},i={iterations}", B64.encode(salt));
    Ok((server_first.clone(), Pending { username: user, client_first_bare: bare.to_string(), server_first, nonce, gs2_header: gs2_header.to_string(), cred }))
}

/// Process client-final-message; returns (server-final-message, username).
pub fn server_final(p: Pending, client_final: &[u8]) -> Result<(String, String), &'static str> {
    let msg = std::str::from_utf8(client_final).map_err(|_| "client-final is not UTF-8")?;
    let idx = msg.rfind(",p=").ok_or("client-final needs a proof")?;
    let (without_proof, proof) = (&msg[..idx], &msg[idx + 3..]);
    let mut channel = None;
    let mut nonce = None;
    for attr in without_proof.split(',') {
        if let Some(v) = attr.strip_prefix("c=") {
            channel = Some(v);
        } else if let Some(v) = attr.strip_prefix("r=") {
            nonce = Some(v);
        }
    }
    if channel != Some(B64.encode(p.gs2_header.as_bytes()).as_str()) {
        return Err("channel binding mismatch");
    }
    if nonce != Some(p.nonce.as_str()) {
        return Err("nonce mismatch");
    }
    let proof: [u8; 32] = B64.decode(proof).ok().and_then(|v| v.try_into().ok()).ok_or("bad proof")?;
    let Some(cred) = p.cred else { return Err("authentication failed") };
    let auth_message = format!("{},{},{}", p.client_first_bare, p.server_first, without_proof);
    let client_sig = hmac(&cred.stored_key, auth_message.as_bytes());
    let mut client_key = [0u8; 32];
    for i in 0..32 {
        client_key[i] = proof[i] ^ client_sig[i];
    }
    if !ct_eq(&h(&client_key), &cred.stored_key) {
        return Err("authentication failed");
    }
    let server_sig = hmac(&cred.server_key, auth_message.as_bytes());
    Ok((format!("v={}", B64.encode(server_sig)), p.username))
}

/// A SCRAM-SHA-256 client (for tests and tools).
pub struct Client {
    user: String,
    password: String,
    cnonce: String,
    first_bare: String,
    server_key: Option<[u8; 32]>,
    auth_message: String,
}

impl Client {
    pub fn new(user: &str, password: &str) -> Client {
        let cnonce = B64.encode(random_bytes::<18>());
        let first_bare = format!("n={},r={cnonce}", user.replace('=', "=3D").replace(',', "=2C"));
        Client { user: user.into(), password: password.into(), cnonce, first_bare, server_key: None, auth_message: String::new() }
    }

    pub fn client_first(&self) -> String {
        format!("n,,{}", self.first_bare)
    }

    pub fn client_final(&mut self, server_first: &[u8]) -> Result<String, &'static str> {
        let sf = std::str::from_utf8(server_first).map_err(|_| "utf8")?;
        let mut nonce = None;
        let mut salt = None;
        let mut iters = None;
        for a in sf.split(',') {
            if let Some(v) = a.strip_prefix("r=") {
                nonce = Some(v);
            } else if let Some(v) = a.strip_prefix("s=") {
                salt = B64.decode(v).ok();
            } else if let Some(v) = a.strip_prefix("i=") {
                iters = v.parse::<u32>().ok();
            }
        }
        let (Some(nonce), Some(salt), Some(iters)) = (nonce, salt, iters) else { return Err("bad server-first") };
        if !nonce.starts_with(&self.cnonce) {
            return Err("server nonce does not extend ours");
        }
        let mut salted = [0u8; 32];
        pbkdf2::pbkdf2_hmac::<Sha256>(self.password.as_bytes(), &salt, iters, &mut salted);
        let client_key = hmac(&salted, b"Client Key");
        let stored = h(&client_key);
        let without_proof = format!("c={},r={nonce}", B64.encode("n,,"));
        self.auth_message = format!("{},{sf},{without_proof}", self.first_bare);
        let sig = hmac(&stored, self.auth_message.as_bytes());
        let proof: Vec<u8> = client_key.iter().zip(sig).map(|(a, b)| a ^ b).collect();
        self.server_key = Some(hmac(&salted, b"Server Key"));
        let _ = &self.user;
        Ok(format!("{without_proof},p={}", B64.encode(proof)))
    }

    /// Verify the server-final message (mutual authentication).
    pub fn verify_server(&self, server_final: &[u8]) -> bool {
        let Some(key) = self.server_key else { return false };
        let expected = format!("v={}", B64.encode(hmac(&key, self.auth_message.as_bytes())));
        ct_eq(expected.as_bytes(), server_final)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc7677_vector() {
        // RFC 7677 section 3 example: user "user", password "pencil".
        let salt = B64.decode("W22ZaJ0SNY7soEsUEjb6gQ==").unwrap();
        let cred = ScramCred::derive(b"pencil", &salt, 4096);
        let p = Pending {
            username: "user".into(),
            client_first_bare: "n=user,r=rOprNGfwEbeRWgbNEkqO".into(),
            server_first: "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096".into(),
            nonce: "rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0".into(),
            gs2_header: "n,,".into(),
            cred: Some(cred.clone()),
        };
        let cf = b"c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=";
        let (sf, user) = server_final(p, cf).unwrap();
        assert_eq!(sf, "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=");
        assert_eq!(user, "user");
        assert!(cred.verify_password(b"pencil"));
        assert!(!cred.verify_password(b"pencil2"));
        assert_eq!(ScramCred::parse(&cred.encode()).unwrap(), cred);
    }

    #[test]
    fn full_exchange_and_failures() {
        let cred = ScramCred::new("s3cret", 4096);
        let lookup = |u: &str| (u == "alice").then(|| cred.clone());
        let fake = [7u8; 32];
        // Success.
        let mut c = Client::new("alice", "s3cret");
        let (sf, st) = server_first(c.client_first().as_bytes(), lookup, &fake, 4096).unwrap();
        let cf = c.client_final(sf.as_bytes()).unwrap();
        let (fin, user) = server_final(st, cf.as_bytes()).unwrap();
        assert_eq!(user, "alice");
        assert!(c.verify_server(fin.as_bytes()));
        // Wrong password.
        let mut c = Client::new("alice", "nope");
        let (sf, st) = server_first(c.client_first().as_bytes(), lookup, &fake, 4096).unwrap();
        assert!(server_final(st, c.client_final(sf.as_bytes()).unwrap().as_bytes()).is_err());
        // Unknown user still gets a plausible, stable salt.
        let c = Client::new("mallory", "x");
        let (sf1, _) = server_first(c.client_first().as_bytes(), lookup, &fake, 4096).unwrap();
        let (sf2, _) = server_first(Client::new("mallory", "y").client_first().as_bytes(), lookup, &fake, 4096).unwrap();
        let salt = |s: &str| s.split(',').find(|a| a.starts_with("s=")).unwrap().to_string();
        assert_eq!(salt(&sf1), salt(&sf2));
        // Channel binding / garbage.
        assert!(server_first(b"p=tls-unique,,n=alice,r=x", lookup, &fake, 4096).is_err());
        assert!(server_first(b"n,,r=x", lookup, &fake, 4096).is_err());
        assert_eq!(unescape("a=2Cb=3Dc").as_deref(), Some("a,b=c"));
        assert_eq!(unescape("bad=xx"), None);
    }
}
