//! Durable copy of messages the server has not acknowledged yet, so they
//! survive a process restart (`persist` feature). The in-memory queue is the
//! working copy; this only mirrors it.

use bytes::BytesMut;
use indimq_codec::{self as codec, Packet, Publish, V5};

use crate::error::{Error, Result};

#[cfg(feature = "persist")]
pub(crate) struct Store {
    db: redb::Database,
    next: u64,
}

#[cfg(feature = "persist")]
const TABLE: redb::TableDefinition<u64, &[u8]> = redb::TableDefinition::new("outbox");

fn enc(p: &Publish) -> Vec<u8> {
    let mut p = p.clone();
    p.dup = false;
    if p.qos != codec::QoS::AtMostOnce {
        p.pkid = 1; // reassigned when sent
    }
    let mut b = BytesMut::new();
    codec::encode(&Packet::Publish(p), &mut b, V5);
    b.to_vec()
}

fn dec(b: &[u8]) -> Option<Publish> {
    let mut buf = BytesMut::from(b);
    match codec::decode(&mut buf, usize::MAX, V5) {
        Ok(Some(Packet::Publish(p))) => Some(p),
        _ => None,
    }
}

#[cfg(feature = "persist")]
fn db_err(e: impl std::fmt::Display) -> Error {
    Error::Io(std::io::Error::other(e.to_string()))
}

#[cfg(feature = "persist")]
impl Store {
    pub(crate) fn open(path: &std::path::Path) -> Result<Store> {
        if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
            std::fs::create_dir_all(dir)?;
        }
        let db = match redb::Database::create(path) {
            // A file from redb 2 (before v0.1.0) can't be read any more.
            Err(redb::DatabaseError::UpgradeRequired(_)) => {
                let mut bak = path.as_os_str().to_owned();
                bak.push(".v2.bak");
                tracing::warn!(path = %path.display(), "client store: old file format, moved aside to .v2.bak");
                std::fs::rename(path, &bak)?;
                redb::Database::create(path)
            }
            r => r,
        }
        .map_err(db_err)?;
        let tx = db.begin_write().map_err(db_err)?;
        tx.open_table(TABLE).map_err(db_err)?;
        tx.commit().map_err(db_err)?;
        Ok(Store { db, next: 1 })
    }

    /// Messages left from an earlier run, oldest first.
    pub(crate) fn load(&mut self) -> Result<Vec<(u64, Publish)>> {
        use redb::{ReadableDatabase, ReadableTable, ReadableTableMetadata};
        let tx = self.db.begin_read().map_err(db_err)?;
        let t = tx.open_table(TABLE).map_err(db_err)?;
        let mut out = Vec::with_capacity(t.len().map_err(db_err)? as usize);
        for row in t.iter().map_err(db_err)? {
            let (k, v) = row.map_err(db_err)?;
            if let Some(p) = dec(v.value()) {
                out.push((k.value(), p));
            }
            self.next = self.next.max(k.value() + 1);
        }
        Ok(out)
    }

    pub(crate) fn put(&mut self, p: &Publish) -> Option<u64> {
        let id = self.next;
        self.next += 1;
        let r = (|| -> Result<()> {
            let tx = self.db.begin_write().map_err(db_err)?;
            tx.open_table(TABLE).map_err(db_err)?.insert(id, enc(p).as_slice()).map_err(db_err)?;
            tx.commit().map_err(db_err)
        })();
        match r {
            Ok(()) => Some(id),
            Err(e) => {
                tracing::warn!("client store: could not save message: {e}");
                None
            }
        }
    }

    pub(crate) fn remove(&mut self, id: u64) {
        let r = (|| -> Result<()> {
            // Not fsynced: the next durable commit (a put, or the one on
            // drop) persists it. Lost, it only means a duplicate resend.
            let mut tx = self.db.begin_write().map_err(db_err)?;
            tx.set_durability(redb::Durability::None).map_err(db_err)?;
            tx.open_table(TABLE).map_err(db_err)?.remove(id).map_err(db_err)?;
            tx.commit().map_err(db_err)
        })();
        if let Err(e) = r {
            tracing::warn!("client store: could not remove message: {e}");
        }
    }
}

#[cfg(feature = "persist")]
impl Drop for Store {
    /// Makes the last non-durable removals durable.
    fn drop(&mut self) {
        if let Ok(tx) = self.db.begin_write() {
            let _ = tx.commit();
        }
    }
}

/// Without the `persist` feature there is nothing to store.
#[cfg(not(feature = "persist"))]
pub(crate) struct Store;

#[cfg(not(feature = "persist"))]
impl Store {
    pub(crate) fn open(_: &std::path::Path) -> Result<Store> {
        Err(Error::Unsupported("a message store (enable the `persist` feature)"))
    }
    pub(crate) fn load(&mut self) -> Result<Vec<(u64, Publish)>> {
        Ok(Vec::new())
    }
    pub(crate) fn put(&mut self, p: &Publish) -> Option<u64> {
        let _ = (enc, dec, p);
        None
    }
    pub(crate) fn remove(&mut self, _: u64) {}
}
