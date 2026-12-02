use std::sync::Arc;

use tonic::{Request, Response, Status};

use crate::kv_raft::raft::Raft;
use crate::proto::kv::kv_service_server::KvService;
use crate::proto::kv::{GetArgs, GetReply, PutArgs, PutReply};

pub struct RSM {
    raft: Arc<Raft>,
}

impl RSM {
    pub fn new(raft: Arc<Raft>) -> Arc<Self> {
        Arc::new(Self { raft })
    }

    pub fn raft(&self) -> &Arc<Raft> {
        &self.raft
    }
}

/// Handle client Get/Put RPCs by replicating them through Raft.
#[tonic::async_trait]
impl KvService for RSM {
    async fn get(&self, request: Request<GetArgs>) -> Result<Response<GetReply>, Status> {
        todo!()
    }

    async fn put(&self, request: Request<PutArgs>) -> Result<Response<PutReply>, Status> {
        todo!()
    }
}
