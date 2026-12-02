use std::sync::Arc;

use tonic::{Request, Response, Status};

use crate::persister::Persister;
use crate::proto::raft::raft_service_server::RaftService;
use crate::proto::raft::{
    AppendEntriesArgs, AppendEntriesReply, RaftServiceClient, RequestVoteArgs, RequestVoteReply,
};

// TODO: define the RPC messages in proto/raft.proto.

// TODO: define persistent state.

pub struct Raft {
    me: usize,
    peers: Vec<RaftServiceClient>,
    persister: Persister,
    // TODO: add persistent and volatile Raft state.
}

impl Raft {
    /// Create a Raft peer. `peers[i]` sends Raft RPCs to peer `i`, including `me`.
    pub fn new(me: usize, peers: Vec<RaftServiceClient>, persister: Persister) -> Arc<Self> {
        // TODO: start background tasks after state initialization.
        Arc::new(Self {
            me,
            peers,
            persister,
        })
    }

    /// Return (current_term, is_leader).
    pub async fn get_state(&self) -> (u64, bool) {
        todo!()
    }

    /// Submit a command to the log.
    pub async fn submit(&self, command: &str) -> Option<(usize, u64)> {
        todo!()
    }

    /// Return the committed command at `index`.
    pub async fn get_committed(&self, index: usize) -> Option<String> {
        todo!()
    }
}

/// Handle Raft RPCs from other peers.
#[tonic::async_trait]
impl RaftService for Raft {
    async fn request_vote(
        &self,
        request: Request<RequestVoteArgs>,
    ) -> Result<Response<RequestVoteReply>, Status> {
        todo!()
    }

    async fn append_entries(
        &self,
        request: Request<AppendEntriesArgs>,
    ) -> Result<Response<AppendEntriesReply>, Status> {
        todo!()
    }
}
