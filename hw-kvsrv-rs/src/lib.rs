pub use kvsrv_lib::client;
pub use kvsrv_lib::persister;
pub use kvsrv_lib::rand;
pub use kvsrv_lib::rpc;
pub use kvsrv_lib::timeline;

pub mod proto {
    pub mod kv {
        tonic::include_proto!("kv");

        pub type KvServiceClient = kv_service_client::KvServiceClient<crate::rpc::Channel>;
    }
    pub mod raft {
        tonic::include_proto!("raft");

        pub type RaftServiceClient = raft_service_client::RaftServiceClient<crate::rpc::Channel>;
    }
}

pub mod kv_raft;
pub mod kv_single;
pub mod lock;
