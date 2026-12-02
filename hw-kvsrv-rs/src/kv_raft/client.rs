use async_trait::async_trait;

use crate::client::*;
use crate::proto::kv::KvServiceClient;

pub struct Client {
    /// One generated gRPC client per replica, indexed by server ID.
    servers: Vec<KvServiceClient>,
    // TODO: cache leader and client state.
}

impl Client {
    pub fn new(servers: Vec<KvServiceClient>) -> Self {
        Self { servers }
    }
}

#[async_trait]
impl KvClient for Client {
    async fn get(&self, key: &str) -> Result<(String, Version), KVError> {
        todo!()
    }

    async fn put(&self, key: &str, value: &str, version: Version) -> Result<(), KVError> {
        todo!()
    }
}
