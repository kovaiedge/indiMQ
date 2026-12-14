//! Authentication and dynamic ACLs.
//!
//! Users and ACL rules live in an in-memory [`AuthStore`] that can change
//! at runtime:
//!
//! * **MQTT admin API**: a superuser publishes JSON to `$admin/auth/<op>`;
//!   the reply goes to the MQTT 5 Response Topic (with Correlation Data) or
//!   to `$admin/response/<client id>`.
//! * **File**: `acl_file` is reloaded when it changes on disk (and on
//!   SIGHUP in `indimqd`); with `persist = true` every API change is
//!   written back to it.
//! * **Rust API**: [`AuthStore`] methods, for embedders.
//!
//! After every change, existing subscriptions are re-checked and revoked if
//! no longer allowed, and clients of a removed user are disconnected.
//!
//! ```toml
//! [auth]
//! acl_file = "/etc/indimq/acl.toml"
//! persist = true
//! acl_default = "deny"
//!
//! [[auth.users]]
//! username = "admin"
//! password = "change-me"
//! superuser = true
//!
//! [[auth.acl]]
//! id = "devices-own-tree"
//! permission = "allow"
//! action = "all"
//! topic = "devices/%c/#"      # %c = client id, %u = username
//! listener = "plant-tls"      # optional: only on this listener
//! ```
//!
//! Admin operations: `list`, `user/add`, `user/remove`, `acl/add`,
//! `acl/remove`, `acl/replace`, `acl/default`, `reload`, `clients`, `kick`.

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, OnceLock,
    },
    time::{Duration, SystemTime},
};

pub mod scram;

use indimq::{Action, AuthState, AuthStep, BrokerHandle, Bytes, ClientInfo, ConnectInfo, Decision, Flow, Hook, Message, Properties, QoS, WeakBrokerHandle};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tracing::{info, warn};

pub const ADMIN_PREFIX: &str = "$admin/auth/";
pub const ADMIN_RESPONSE_PREFIX: &str = "$admin/response/";

/// The `[auth]` section: users, SCRAM-SHA-256 and ACL rules.
#[derive(Debug, Clone, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AuthConfig {
    /// MQTT users (`[[auth.users]]`).
    #[serde(default)]
    pub users: Vec<User>,
    /// ACL rules (`[[auth.acl]]`), checked in order; the first match decides.
    #[serde(default)]
    pub acl: Vec<AclRule>,
    /// Decision when no ACL rule matches.
    #[serde(default)]
    pub acl_default: Permission,
    /// File with users and ACL rules (TOML: `acl_default`, `users`, `acl`),
    /// loaded at start if present and reloaded when it changes or on SIGHUP.
    #[serde(default)]
    pub acl_file: Option<PathBuf>,
    /// Write changes from the dashboard and the `$admin` API back to `acl_file`.
    #[serde(default)]
    pub persist: bool,
    /// Check `acl_file` for changes every N seconds (0 = only on SIGHUP).
    #[serde(default = "d_watch")]
    pub watch_secs: u64,
    /// PBKDF2 iterations for new SCRAM-SHA-256 credentials (at least 4096).
    #[serde(default = "d_iter")]
    pub scram_iterations: u32,
    /// Offer MQTT 5 enhanced authentication with SCRAM-SHA-256.
    #[serde(default = "d_true")]
    pub enhanced_auth: bool,
}

fn d_iter() -> u32 {
    scram::MIN_ITERATIONS
}
fn d_true() -> bool {
    true
}

impl Default for AuthConfig {
    fn default() -> Self {
        AuthConfig {
            users: Vec::new(),
            acl: Vec::new(),
            acl_default: Permission::default(),
            acl_file: None,
            persist: false,
            watch_secs: d_watch(),
            scram_iterations: d_iter(),
            enhanced_auth: true,
        }
    }
}

fn d_watch() -> u64 {
    5
}

/// On-disk format of `acl_file`.
#[derive(Debug, Clone, Deserialize, Serialize, Default)]
#[serde(deny_unknown_fields)]
pub struct AuthFile {
    #[serde(default)]
    pub acl_default: Permission,
    #[serde(default)]
    pub users: Vec<User>,
    #[serde(default)]
    pub acl: Vec<AclRule>,
}

/// An MQTT user (`[[auth.users]]`). Give one of `password_hash`, `password` or `password_sha256`.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct User {
    /// The MQTT username.
    pub username: String,
    /// Plain-text password (development only); stored as SCRAM credentials when persisted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password: Option<String>,
    /// `SCRAM-SHA-256$<iter>:<salt>$<StoredKey>:<ServerKey>`, from
    /// `indimqd --password-hash '<password>'` (preferred).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password_hash: Option<String>,
    /// Legacy: hex(sha256(salt + password)). Works for CONNECT passwords, not
    /// for SCRAM enhanced authentication.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password_sha256: Option<String>,
    /// Salt for `password_sha256`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub salt: String,
    /// Bypass ACL rules and allow the `$admin/auth/` API.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub superuser: bool,
}

/// Allow or deny.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, Default)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum Permission {
    #[default]
    Allow,
    Deny,
}

/// What an ACL rule covers.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum AclAction {
    Publish,
    Subscribe,
    All,
}

/// An ACL rule (`[[auth.acl]]`).
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AclRule {
    /// Stable id for the admin API (assigned if omitted).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// `allow` or `deny`.
    pub permission: Permission,
    /// `publish`, `subscribe` or `all`.
    pub action: AclAction,
    /// Topic filter; `%u` and `%c` stand for the client's username and client id.
    pub topic: String,
    /// Only applies to this username.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    /// Only applies to this client id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clientid: Option<String>,
    /// Only applies to clients on this listener.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listener: Option<String>,
}

enum Secret {
    Scram(scram::ScramCred),
    LegacySha256 { hash: [u8; 32], salt: String },
}

struct Cred {
    secret: Secret,
    superuser: bool,
}

impl Cred {
    fn verify(&self, pw: &[u8]) -> bool {
        match &self.secret {
            Secret::Scram(c) => c.verify_password(pw),
            Secret::LegacySha256 { hash, salt } => ct_eq(&sha256(salt, pw), hash),
        }
    }
}

#[derive(Default)]
struct Data {
    scram_iterations: u32,
    users: HashMap<String, Cred>,
    acl: Vec<AclRule>,
    default: Permission,
    next_rule_id: u64,
}

fn sha256(salt: &str, pw: &[u8]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(salt.as_bytes());
    h.update(pw);
    h.finalize().into()
}

/// Hash a password for the config file: `hex(sha256(salt + password))`.
pub fn hash_password(salt: &str, password: &str) -> String {
    hex::encode(sha256(salt, password.as_bytes()))
}

use scram::ct_eq;

/// Does ACL filter `acl` cover subscription filter `sub`?
fn covers(acl: &str, sub: &str) -> bool {
    let mut a = acl.split('/');
    let mut s = sub.split('/');
    loop {
        match (a.next(), s.next()) {
            (Some("#"), _) => return true,
            (Some("+"), Some(l)) if l != "#" => {}
            (Some(x), Some(y)) if x == y => {}
            (None, None) => return true,
            _ => return false,
        }
    }
}

fn cred_of(u: &User, iterations: u32) -> Result<Cred, String> {
    let secret = match (&u.password_hash, &u.password_sha256, &u.password) {
        (Some(h), _, _) => Secret::Scram(scram::ScramCred::parse(h).map_err(|e| format!("user '{}': {e}", u.username))?),
        (None, Some(h), _) => {
            let v = hex::decode(h).map_err(|e| format!("user '{}': bad password_sha256: {e}", u.username))?;
            Secret::LegacySha256 { hash: v.try_into().map_err(|_| format!("user '{}': password_sha256 must be 32 bytes", u.username))?, salt: u.salt.clone() }
        }
        (None, None, Some(p)) => Secret::Scram(scram::ScramCred::new(p, iterations)),
        (None, None, None) => return Err(format!("user '{}' has no password", u.username)),
    };
    Ok(Cred { secret, superuser: u.superuser })
}

fn validate_rule(r: &AclRule) -> Result<(), String> {
    let t = r.topic.replace("%c", "x").replace("%u", "x");
    if indimq::codec::valid_filter(&t) {
        Ok(())
    } else {
        Err(format!("invalid ACL topic '{}'", r.topic))
    }
}

/// Live users and ACL rules.
pub struct AuthStore {
    data: RwLock<Data>,
    /// username -> sha256(password) of the last successful PBKDF2 check,
    /// so reconnect storms don't pay PBKDF2 for every CONNECT.
    verified: Mutex<HashMap<String, [u8; 32]>>,
    /// Per-process key for fake SCRAM salts of unknown users.
    fake_key: [u8; 32],
    /// Burned on unknown users so their CONNECT costs the same as a known one.
    dummy: scram::ScramCred,
    generation: AtomicU64,
    file: Option<PathBuf>,
    persist: bool,
    file_mtime: Mutex<Option<SystemTime>>,
    broker: OnceLock<WeakBrokerHandle>,
}

#[derive(Debug, Clone, Serialize)]
pub struct UserSummary {
    pub username: String,
    pub superuser: bool,
}

impl AuthStore {
    fn new(file: Option<PathBuf>, persist: bool) -> AuthStore {
        AuthStore {
            data: RwLock::new(Data::default()),
            verified: Mutex::new(HashMap::new()),
            fake_key: scram::random_bytes::<32>(),
            // Random password: the dummy only equalises timing and must never match.
            dummy: scram::ScramCred::derive(&scram::random_bytes::<32>(), &scram::random_bytes::<16>(), scram::MIN_ITERATIONS),
            generation: AtomicU64::new(0),
            file,
            persist,
            file_mtime: Mutex::new(None),
            broker: OnceLock::new(),
        }
    }

    fn load(&self, f: AuthFile, iterations: u32) -> Result<(), String> {
        let iterations = iterations.max(scram::MIN_ITERATIONS);
        let mut users = HashMap::new();
        for u in &f.users {
            users.insert(u.username.clone(), cred_of(u, iterations)?);
        }
        let mut d = Data { scram_iterations: iterations, users, acl: Vec::new(), default: f.acl_default, next_rule_id: 1 };
        for mut r in f.acl {
            validate_rule(&r)?;
            if r.id.is_none() {
                r.id = Some(format!("r{}", d.next_rule_id));
                d.next_rule_id += 1;
            }
            d.acl.push(r);
        }
        *self.data.write() = d;
        self.verified.lock().clear();
        self.generation.fetch_add(1, Ordering::Release);
        Ok(())
    }

    /// Changes so far (bumped on every modification).
    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    pub fn users(&self) -> Vec<UserSummary> {
        let mut v: Vec<UserSummary> = self.data.read().users.iter().map(|(k, c)| UserSummary { username: k.clone(), superuser: c.superuser }).collect();
        v.sort_by(|a, b| a.username.cmp(&b.username));
        v
    }

    pub fn rules(&self) -> Vec<AclRule> {
        self.data.read().acl.clone()
    }

    pub fn default_permission(&self) -> Permission {
        self.data.read().default
    }

    pub fn upsert_user(&self, username: &str, password: &str, superuser: bool) -> Result<(), String> {
        if username.is_empty() || password.is_empty() {
            return Err("username and password are required".into());
        }
        let iters = self.data.read().scram_iterations.max(scram::MIN_ITERATIONS);
        let cred = Cred { secret: Secret::Scram(scram::ScramCred::new(password, iters)), superuser };
        self.data.write().users.insert(username.to_string(), cred);
        self.verified.lock().remove(username);
        self.changed();
        Ok(())
    }

    /// Grant or revoke superuser without changing the password.
    pub fn set_superuser(&self, username: &str, superuser: bool) -> bool {
        let changed = match self.data.write().users.get_mut(username) {
            Some(c) => {
                c.superuser = superuser;
                true
            }
            None => false,
        };
        if changed {
            self.verified.lock().remove(username);
            self.changed();
        }
        changed
    }

    /// Remove a user and disconnect their clients.
    pub fn remove_user(&self, username: &str) -> bool {
        let removed = self.data.write().users.remove(username).is_some();
        self.verified.lock().remove(username);
        if removed {
            if let Some(b) = self.broker() {
                for c in b.clients().into_iter().filter(|c| c.connected && c.username.as_deref() == Some(username)) {
                    b.kick(&c.client_id);
                }
            }
            self.changed();
        }
        removed
    }

    /// Add a rule at `position` (end if `None`); returns its id.
    pub fn add_rule(&self, mut rule: AclRule, position: Option<usize>) -> Result<String, String> {
        validate_rule(&rule)?;
        let id = {
            let mut d = self.data.write();
            if rule.id.as_ref().is_some_and(|id| d.acl.iter().any(|r| r.id.as_ref() == Some(id))) {
                return Err(format!("rule id '{}' already exists", rule.id.unwrap()));
            }
            if rule.id.is_none() {
                rule.id = Some(format!("r{}", d.next_rule_id));
                d.next_rule_id += 1;
            }
            let id = rule.id.clone().unwrap();
            let pos = position.unwrap_or(d.acl.len()).min(d.acl.len());
            d.acl.insert(pos, rule);
            id
        };
        self.changed();
        Ok(id)
    }

    pub fn remove_rule(&self, id: &str) -> bool {
        let removed = {
            let mut d = self.data.write();
            let before = d.acl.len();
            d.acl.retain(|r| r.id.as_deref() != Some(id));
            d.acl.len() != before
        };
        if removed {
            self.changed();
        }
        removed
    }

    pub fn replace_rules(&self, rules: Vec<AclRule>) -> Result<(), String> {
        for r in &rules {
            validate_rule(r)?;
        }
        {
            let mut d = self.data.write();
            d.acl.clear();
            for mut r in rules {
                if r.id.is_none() {
                    r.id = Some(format!("r{}", d.next_rule_id));
                    d.next_rule_id += 1;
                }
                d.acl.push(r);
            }
        }
        self.changed();
        Ok(())
    }

    pub fn set_default(&self, p: Permission) {
        self.data.write().default = p;
        self.changed();
    }

    /// Re-read `acl_file`.
    pub fn reload(&self) -> Result<(), String> {
        let Some(path) = &self.file else { return Err("no acl_file configured".into()) };
        let f = read_file(path)?;
        let iters = self.data.read().scram_iterations;
        self.load(f, iters)?;
        *self.file_mtime.lock() = mtime(path);
        self.revalidate();
        info!(path = %path.display(), "ACL file reloaded");
        Ok(())
    }

    fn broker(&self) -> Option<BrokerHandle> {
        self.broker.get().and_then(|w| w.upgrade())
    }

    fn changed(&self) {
        self.generation.fetch_add(1, Ordering::Release);
        if self.persist {
            if let Err(e) = self.save() {
                warn!("could not persist ACL changes: {e}");
            }
        }
        self.revalidate();
    }

    fn revalidate(&self) {
        if let Some(b) = self.broker() {
            let n = b.revalidate_subscriptions();
            if n > 0 {
                info!(revoked = n, "ACL change revoked subscriptions");
            }
        }
    }

    /// Replace all users, rules and the default decision (restore from a
    /// backup). Written to `acl_file` when `persist = true`.
    pub fn import(&self, f: AuthFile) -> Result<(), String> {
        let iters = self.data.read().scram_iterations;
        self.load(f, iters)?;
        self.changed();
        Ok(())
    }

    /// Current users and rules in file form (passwords hashed).
    pub fn export(&self) -> AuthFile {
        let d = self.data.read();
        let mut users: Vec<User> = d
            .users
            .iter()
            .map(|(k, c)| match &c.secret {
                Secret::Scram(s) => User {
                    username: k.clone(),
                    password: None,
                    password_hash: Some(s.encode()),
                    password_sha256: None,
                    salt: String::new(),
                    superuser: c.superuser,
                },
                Secret::LegacySha256 { hash, salt } => User {
                    username: k.clone(),
                    password: None,
                    password_hash: None,
                    password_sha256: Some(hex::encode(hash)),
                    salt: salt.clone(),
                    superuser: c.superuser,
                },
            })
            .collect();
        users.sort_by(|a, b| a.username.cmp(&b.username));
        AuthFile { acl_default: d.default, users, acl: d.acl.clone() }
    }

    fn save(&self) -> Result<(), String> {
        let Some(path) = &self.file else { return Ok(()) };
        let text = toml::to_string_pretty(&self.export()).map_err(|e| e.to_string())?;
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, format!("# Managed by IndiMQ (admin API changes are written here).\n{text}")).map_err(|e| e.to_string())?;
        std::fs::rename(&tmp, path).map_err(|e| e.to_string())?;
        *self.file_mtime.lock() = mtime(path);
        Ok(())
    }

    fn check(&self, c: &ClientInfo, action: Action, topic: &str) -> Permission {
        let d = self.data.read();
        let user = c.username.as_deref();
        if user.and_then(|u| d.users.get(u)).is_some_and(|u| u.superuser) {
            return Permission::Allow;
        }
        if topic.starts_with("$admin/") {
            return Permission::Deny;
        }
        for r in &d.acl {
            let act_ok = matches!((r.action, action), (AclAction::All, _) | (AclAction::Publish, Action::Publish) | (AclAction::Subscribe, Action::Subscribe));
            if !act_ok
                || r.username.as_deref().is_some_and(|u| Some(u) != user)
                || r.clientid.as_deref().is_some_and(|id| id != &*c.client_id)
                || r.listener.as_deref().is_some_and(|l| l != &*c.listener)
            {
                continue;
            }
            let filter = if r.topic.contains('%') {
                if r.topic.contains("%u") && user.is_none() {
                    continue;
                }
                std::borrow::Cow::Owned(r.topic.replace("%c", &c.client_id).replace("%u", user.unwrap_or("")))
            } else {
                std::borrow::Cow::Borrowed(r.topic.as_str())
            };
            let hit = match action {
                Action::Publish => indimq::codec::matches(&filter, topic),
                Action::Subscribe => covers(&filter, topic.strip_prefix("$share/").and_then(|r| r.split_once('/')).map(|x| x.1).unwrap_or(topic)),
            };
            if hit {
                return r.permission;
            }
        }
        d.default
    }

    /// Check a CONNECT password, with a cache of recent successes.
    fn verify(&self, user: &str, pw: &[u8]) -> bool {
        let fp = sha256(user, pw);
        if self.verified.lock().get(user).is_some_and(|v| ct_eq(v, &fp)) {
            // Still must exist (removal clears the cache entry too).
            return self.data.read().users.contains_key(user);
        }
        let ok = {
            let d = self.data.read();
            match d.users.get(user) {
                Some(c) => c.verify(pw),
                None => {
                    // Same cost as a real check: no user enumeration by timing.
                    let _ = self.dummy.verify_password(pw);
                    false
                }
            }
        };
        if ok {
            let mut v = self.verified.lock();
            if v.len() > 100_000 {
                v.clear();
            }
            v.insert(user.to_string(), fp);
        }
        ok
    }

    fn scram_cred(&self, user: &str) -> Option<scram::ScramCred> {
        match &self.data.read().users.get(user)?.secret {
            Secret::Scram(c) => Some(c.clone()),
            Secret::LegacySha256 { .. } => None,
        }
    }

    fn is_superuser(&self, c: &ClientInfo) -> bool {
        c.username.as_deref().and_then(|u| self.data.read().users.get(u).map(|c| c.superuser)).unwrap_or(false)
    }
}

fn mtime(p: &Path) -> Option<SystemTime> {
    std::fs::metadata(p).and_then(|m| m.modified()).ok()
}

fn read_file(p: &Path) -> Result<AuthFile, String> {
    let s = std::fs::read_to_string(p).map_err(|e| format!("{}: {e}", p.display()))?;
    toml::from_str(&s).map_err(|e| format!("{}: {e}", p.display()))
}

/// The auth plugin: register it with `Broker::builder().hook_arc(...)`.
pub struct AuthPlugin {
    store: Arc<AuthStore>,
    watch: Duration,
    enhanced: bool,
}

impl AuthPlugin {
    pub fn new(cfg: AuthConfig) -> Result<AuthPlugin, String> {
        let store = AuthStore::new(cfg.acl_file.clone(), cfg.persist);
        let inline = AuthFile { acl_default: cfg.acl_default, users: cfg.users, acl: cfg.acl };
        let it = cfg.scram_iterations;
        match &cfg.acl_file {
            Some(p) if p.exists() => {
                store.load(read_file(p)?, it)?;
                *store.file_mtime.lock() = mtime(p);
            }
            Some(_) => {
                store.load(inline, it)?;
                if cfg.persist {
                    store.save()?;
                }
            }
            None => store.load(inline, it)?,
        }
        Ok(AuthPlugin { store: Arc::new(store), watch: Duration::from_secs(cfg.watch_secs), enhanced: cfg.enhanced_auth })
    }

    /// Handle for runtime changes (and for SIGHUP reloads).
    pub fn store(&self) -> Arc<AuthStore> {
        self.store.clone()
    }

    fn admin(&self, client: &ClientInfo, op: &str, body: &[u8]) -> Value {
        let req: Value = if body.is_empty() { json!({}) } else { serde_json::from_slice(body).unwrap_or(Value::Null) };
        let st = &self.store;
        let s = |k: &str| req.get(k).and_then(|v| v.as_str()).map(str::to_owned);
        let r: Result<Value, String> = (|| match op {
            "list" => Ok(json!({ "users": st.users(), "acl": st.rules(), "acl_default": st.default_permission(), "generation": st.generation() })),
            "user/add" => {
                let (Some(u), Some(p)) = (s("username"), s("password")) else { return Err("username and password are required".into()) };
                st.upsert_user(&u, &p, req.get("superuser").and_then(|v| v.as_bool()).unwrap_or(false))?;
                Ok(json!({ "username": u }))
            }
            "user/remove" => {
                let u = s("username").ok_or("username is required")?;
                if st.remove_user(&u) {
                    Ok(json!({ "removed": u }))
                } else {
                    Err(format!("no user '{u}'"))
                }
            }
            "acl/add" => {
                let rule: AclRule = serde_json::from_value(req.get("rule").cloned().unwrap_or(Value::Null)).map_err(|e| format!("rule: {e}"))?;
                let pos = req.get("position").and_then(|v| v.as_u64()).map(|v| v as usize);
                Ok(json!({ "id": st.add_rule(rule, pos)? }))
            }
            "acl/remove" => {
                let id = s("id").ok_or("id is required")?;
                if st.remove_rule(&id) {
                    Ok(json!({ "removed": id }))
                } else {
                    Err(format!("no rule '{id}'"))
                }
            }
            "acl/replace" => {
                let rules: Vec<AclRule> = serde_json::from_value(req.get("rules").cloned().unwrap_or(Value::Null)).map_err(|e| format!("rules: {e}"))?;
                st.replace_rules(rules)?;
                Ok(json!({ "count": st.rules().len() }))
            }
            "acl/default" => {
                let p: Permission = serde_json::from_value(req.get("permission").cloned().unwrap_or(Value::Null)).map_err(|e| format!("permission: {e}"))?;
                st.set_default(p);
                Ok(json!({ "acl_default": p }))
            }
            "reload" => st.reload().map(|_| json!({ "generation": st.generation() })),
            "clients" => {
                let b = st.broker().ok_or("broker gone")?;
                Ok(Value::Array(
                    b.clients()
                        .into_iter()
                        .map(|c| json!({"client_id": c.client_id, "username": c.username, "connected": c.connected, "protocol": c.protocol, "listener": c.listener, "subscriptions": c.subscriptions, "queued": c.queued}))
                        .collect(),
                ))
            }
            "kick" => {
                let id = s("client_id").ok_or("client_id is required")?;
                let b = st.broker().ok_or("broker gone")?;
                if b.kick(&id) {
                    Ok(json!({ "kicked": id }))
                } else {
                    Err(format!("client '{id}' is not connected"))
                }
            }
            _ => Err(format!("unknown operation '{op}'")),
        })();
        info!(admin = %client.client_id, op, ok = r.is_ok(), "admin request");
        match r {
            Ok(data) => json!({ "ok": true, "op": op, "data": data }),
            Err(e) => json!({ "ok": false, "op": op, "error": e }),
        }
    }
}

impl Hook for AuthPlugin {
    fn name(&self) -> &str {
        "auth"
    }

    fn on_start(&self, broker: &BrokerHandle) {
        let _ = self.store.broker.set(broker.downgrade());
        if let (Some(path), false) = (self.store.file.clone(), self.watch.is_zero()) {
            let weak = Arc::downgrade(&self.store);
            let every = self.watch;
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(every);
                loop {
                    tick.tick().await;
                    let Some(st) = weak.upgrade() else { return };
                    let now = mtime(&path);
                    if now.is_some() && now != *st.file_mtime.lock() {
                        if let Err(e) = st.reload() {
                            warn!("ACL file reload failed (keeping previous rules): {e}");
                            *st.file_mtime.lock() = now;
                        }
                    }
                }
            });
        }
    }

    fn authenticate(&self, c: &ConnectInfo<'_>) -> Decision {
        let Some(u) = c.username else { return Decision::Continue };
        if self.store.verify(u, c.password.unwrap_or_default()) {
            Decision::Allow
        } else {
            Decision::Deny
        }
    }

    fn supports_auth_method(&self, method: &str) -> bool {
        self.enhanced && method == scram::METHOD
    }

    fn auth_exchange(&self, _c: &ConnectInfo<'_>, _method: &str, data: Option<&[u8]>, state: &mut AuthState) -> AuthStep {
        let st = &self.store;
        match state.take() {
            None => {
                let iters = st.data.read().scram_iterations;
                match scram::server_first(data.unwrap_or_default(), |u| st.scram_cred(u), &st.fake_key, iters) {
                    Ok((reply, pending)) => {
                        *state = Some(Box::new(pending));
                        AuthStep::Continue(Some(Bytes::from(reply.into_bytes())))
                    }
                    Err(e) => {
                        info!("SCRAM rejected: {e}");
                        AuthStep::Fail(indimq::codec::reason::BAD_AUTHENTICATION_METHOD)
                    }
                }
            }
            Some(prev) => {
                let Ok(pending) = prev.downcast::<scram::Pending>() else { return AuthStep::Fail(indimq::codec::reason::PROTOCOL_ERROR) };
                let user = pending.username.clone();
                match scram::server_final(*pending, data.unwrap_or_default()) {
                    Ok((reply, user)) => AuthStep::Success { data: Some(Bytes::from(reply.into_bytes())), username: Some(user) },
                    Err(e) => {
                        info!(user, "SCRAM failed: {e}");
                        AuthStep::Fail(indimq::codec::reason::NOT_AUTHORIZED)
                    }
                }
            }
        }
    }

    fn authorize(&self, c: &ClientInfo, action: Action, topic: &str) -> Decision {
        // Internal publishers ($broker, $rule/..., $sparkplug) are trusted.
        if c.peer.is_none() && c.client_id.starts_with('$') {
            return Decision::Allow;
        }
        match self.store.check(c, action, topic) {
            Permission::Allow => Decision::Continue,
            Permission::Deny => Decision::Deny,
        }
    }

    fn on_publish(&self, client: &ClientInfo, msg: &mut Message) -> Flow {
        let Some(op) = msg.topic.strip_prefix(ADMIN_PREFIX) else { return Flow::Continue };
        if !self.store.is_superuser(client) {
            return Flow::Drop;
        }
        let reply = self.admin(client, op, &msg.payload);
        let (topic, mut props) = match msg.props.as_ref().and_then(|p| p.response_topic.clone()) {
            Some(t) => (t.to_string(), Properties { correlation_data: msg.props.as_ref().and_then(|p| p.correlation_data.clone()), ..Default::default() }),
            None => (format!("{ADMIN_RESPONSE_PREFIX}{}", client.client_id), Properties::default()),
        };
        props.content_type = Some("application/json".into());
        if let Some(b) = self.store.broker() {
            let m = Message::new(topic, serde_json::to_vec(&reply).unwrap_or_default(), QoS::AtLeastOnce, false, "$admin".into()).with_props(props);
            b.publish_raw(m);
        }
        Flow::Drop
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn client(id: &str, user: Option<&str>) -> ClientInfo {
        ClientInfo { client_id: id.into(), username: user.map(Arc::from), peer: Some("127.0.0.1:1".parse().unwrap()), protocol: 4, listener: "tcp".into() }
    }

    fn rule(p: Permission, a: AclAction, t: &str) -> AclRule {
        AclRule { id: None, permission: p, action: a, topic: t.into(), username: None, clientid: None, listener: None }
    }

    fn auth() -> AuthPlugin {
        AuthPlugin::new(AuthConfig {
            users: vec![
                User { username: "dev".into(), password: Some("pw".into()), password_hash: None, password_sha256: None, salt: "s".into(), superuser: false },
                User {
                    username: "root".into(),
                    password: None,
                    password_hash: None,
                    password_sha256: Some(hash_password("", "toor")),
                    salt: "".into(),
                    superuser: true,
                },
            ],
            acl: vec![rule(Permission::Allow, AclAction::All, "devices/%c/#"), rule(Permission::Allow, AclAction::Subscribe, "broadcast/+")],
            acl_default: Permission::Deny,
            ..Default::default()
        })
        .unwrap()
    }

    #[test]
    fn authentication() {
        let a = auth();
        let ci = |u, p: &'static [u8]| ConnectInfo {
            client_id: "c",
            username: Some(u),
            password: Some(p),
            peer: None,
            clean_session: true,
            protocol: 4,
            listener: "tcp",
        };
        assert_eq!(a.authenticate(&ci("dev", b"pw")), Decision::Allow);
        assert_eq!(a.authenticate(&ci("dev", b"nope")), Decision::Deny);
        assert_eq!(a.authenticate(&ci("root", b"toor")), Decision::Allow);
        assert_eq!(a.authenticate(&ci("ghost", b"x")), Decision::Deny);
    }

    #[test]
    fn acl() {
        let a = auth();
        let c = client("gw1", Some("dev"));
        assert_eq!(a.authorize(&c, Action::Publish, "devices/gw1/temp"), Decision::Continue);
        assert_eq!(a.authorize(&c, Action::Publish, "devices/gw2/temp"), Decision::Deny);
        assert_eq!(a.authorize(&c, Action::Subscribe, "devices/gw1/#"), Decision::Continue);
        assert_eq!(a.authorize(&c, Action::Subscribe, "devices/#"), Decision::Deny);
        assert_eq!(a.authorize(&c, Action::Subscribe, "broadcast/news"), Decision::Continue);
        assert_eq!(a.authorize(&c, Action::Subscribe, "broadcast/#"), Decision::Deny);
        assert_eq!(a.authorize(&c, Action::Publish, "$admin/auth/list"), Decision::Deny);
        assert_eq!(a.authorize(&client("x", Some("root")), Action::Publish, "anything"), Decision::Continue);
    }

    #[test]
    fn dynamic_changes() {
        let a = auth();
        let st = a.store();
        let c = client("gw1", Some("dev"));
        assert_eq!(a.authorize(&c, Action::Publish, "alerts/x"), Decision::Deny);
        let id = st.add_rule(rule(Permission::Allow, AclAction::Publish, "alerts/#"), Some(0)).unwrap();
        assert_eq!(a.authorize(&c, Action::Publish, "alerts/x"), Decision::Continue);
        // Deny rule inserted first wins.
        st.add_rule(AclRule { id: Some("block-gw1".into()), clientid: Some("gw1".into()), ..rule(Permission::Deny, AclAction::All, "#") }, Some(0)).unwrap();
        assert_eq!(a.authorize(&c, Action::Publish, "alerts/x"), Decision::Deny);
        assert!(st.add_rule(AclRule { id: Some("block-gw1".into()), ..rule(Permission::Deny, AclAction::All, "#") }, None).is_err());
        assert!(st.remove_rule("block-gw1"));
        assert!(st.remove_rule(&id));
        assert_eq!(a.authorize(&c, Action::Publish, "alerts/x"), Decision::Deny);
        // Per-listener rule.
        st.add_rule(AclRule { listener: Some("tls".into()), ..rule(Permission::Allow, AclAction::All, "secure/#") }, None).unwrap();
        assert_eq!(a.authorize(&c, Action::Publish, "secure/a"), Decision::Deny);
        let tls = ClientInfo { listener: "tls".into(), ..c.clone() };
        assert_eq!(a.authorize(&tls, Action::Publish, "secure/a"), Decision::Continue);
        // Users.
        st.upsert_user("new", "pw2", false).unwrap();
        let ci = ConnectInfo { client_id: "n", username: Some("new"), password: Some(b"pw2"), peer: None, clean_session: true, protocol: 5, listener: "tcp" };
        assert_eq!(a.authenticate(&ci), Decision::Allow);
        assert!(st.remove_user("new"));
        assert_eq!(a.authenticate(&ci), Decision::Deny);
        // Export never contains plain passwords.
        let ex = st.export();
        assert!(ex.users.iter().all(|u| u.password.is_none() && (u.password_hash.is_some() || u.password_sha256.is_some())));
    }

    #[test]
    fn persist_and_reload() {
        let dir = std::env::temp_dir().join(format!("indimq-acl-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("acl.toml");
        let _ = std::fs::remove_file(&path);
        let a = AuthPlugin::new(AuthConfig {
            users: vec![User {
                username: "dev".into(),
                password: Some("pw".into()),
                password_hash: None,
                password_sha256: None,
                salt: "".into(),
                superuser: false,
            }],
            acl_default: Permission::Deny,
            acl_file: Some(path.clone()),
            persist: true,
            ..Default::default()
        })
        .unwrap();
        a.store().add_rule(AclRule { id: Some("x".into()), ..rule(Permission::Allow, AclAction::All, "x/#") }, None).unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains("id = \"x\"") && text.contains("password_hash = \"SCRAM-SHA-256$") && !text.contains("password = "));
        // A second instance loads the persisted state.
        let b = AuthPlugin::new(AuthConfig { acl_file: Some(path.clone()), ..Default::default() }).unwrap();
        assert_eq!(b.store().rules().len(), 1);
        assert_eq!(b.store().default_permission(), Permission::Deny);
        // Edit the file by hand and reload.
        std::fs::write(&path, "acl_default = \"allow\"\n").unwrap();
        b.store().reload().unwrap();
        assert!(b.store().rules().is_empty());
        assert_eq!(b.store().default_permission(), Permission::Allow);
    }
}
