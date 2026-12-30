//! A session submits at most one change at a time. All records, including the
//! replay receipt, become visible together after the durable commit.
use futures_util::future::BoxFuture;
use sha2::{Digest, Sha256};

pub type Result<T> = std::result::Result<T, String>;
pub type Hash = [u8; 32];

/// Assigned message references have u32 ordinals and follow message rows.
pub const REFERENCE: u8 = 2;

pub struct Op {
    pub id: String,
    pub fingerprint: Hash,
    pub result: Vec<u8>,
}

impl Op {
    pub fn new(id: String, input: &impl serde::Serialize) -> Result<Self> {
        let mut digest = Sha256::new();
        serde_json::to_writer(&mut digest, input).map_err(|e| e.to_string())?;
        Ok(Self {
            id,
            fingerprint: digest.finalize().into(),
            result: Vec::new(),
        })
    }
}

#[derive(Default)]
pub struct Change {
    pub key: String,
    pub version: u64,
    pub meta: Vec<u8>,
    /// Kind, ordinal, encoded value. Empty values remove a record.
    pub records: Vec<(u8, u64, Vec<u8>)>,
    pub blobs: Vec<(Hash, Vec<u8>)>,
    pub op: Option<Op>,
}

pub enum Commit {
    Applied,
    Replay,
}

pub trait Storage: Send + Sync {
    fn index(&self) -> Result<Vec<Vec<u8>>>;
    fn read(&self, key: &str, kind: u8, from: u64, to: u64) -> Result<Vec<(u64, Vec<u8>)>>;
    fn blobs(&self, hashes: &[Hash]) -> Result<Vec<Vec<u8>>>;
    fn receipt(&self, key: &str, id: &str) -> Result<Option<(Hash, Vec<u8>)>>;
    fn commit(&self, change: Change) -> BoxFuture<'_, Result<Commit>>;
}
