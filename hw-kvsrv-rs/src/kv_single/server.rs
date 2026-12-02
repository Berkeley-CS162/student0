use tonic::{Request, Response, Status};

use crate::proto::kv::kv_service_server::KvService;
use crate::proto::kv::{GetArgs, GetReply, PutArgs, PutReply};

pub struct KVServer {
    // TODO: add KV map and synchronization.
}

impl KVServer {
    pub fn new() -> Self {
        todo!()
    }
}

#[tonic::async_trait]
impl KvService for KVServer {
    async fn get(&self, request: Request<GetArgs>) -> Result<Response<GetReply>, Status> {
        // TODO: read the key from request.into_inner() and return a protobuf GetReply.
        todo!()
    }

    async fn put(&self, request: Request<PutArgs>) -> Result<Response<PutReply>, Status> {
        // TODO: apply the versioned write and return a protobuf PutReply.
        todo!()
    }
}
