fn main() {
    println!("cargo:rerun-if-changed=proto");
    unsafe {
        std::env::set_var("PROTOC", protoc_bin_vendored::protoc_bin_path().unwrap());
    }
    tonic_prost_build::configure()
        .compile_protos(&["proto/kv.proto", "proto/raft.proto"], &["proto"])
        .unwrap();
}
