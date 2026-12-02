use async_trait::async_trait;

use crate::client::*;
use crate::proto::kv::KvServiceClient;

pub struct Client {
    rpc: KvServiceClient,
}

impl Client {
    pub fn new(rpc: KvServiceClient) -> Self {
        Client { rpc }
    }
}

#[async_trait]
impl KvClient for Client {
    async fn get(&self, key: &str) -> Result<(String, Version), KVError> {
        // TODO: build a GetArgs from proto/kv.proto, call self.rpc.clone().get(...),
        // and translate the GetReply into the KvClient result.
        todo!()
    }

    async fn put(&self, key: &str, value: &str, version: Version) -> Result<(), KVError> {
        // TODO: build a PutArgs, call self.rpc.clone().put(...), and handle the result.
        todo!()
    }
}
