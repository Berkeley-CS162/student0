use std::{env, path::PathBuf};

fn main() {
    let os = env::var("CARGO_CFG_TARGET_OS").unwrap();
    let arch = env::var("CARGO_CFG_TARGET_ARCH").unwrap();
    let platform = match (os.as_str(), arch.as_str()) {
        ("macos", "aarch64") => "Darwin-arm64",
        ("macos", "x86_64") => "Darwin-x86_64",
        ("linux", "aarch64") => "Linux-aarch64",
        ("linux", "x86_64") => "Linux-x86_64",
        _ => panic!("Please work inside the 162 docker workspace enviornent"),
    };
    let object = PathBuf::from("../proto/bin").join(format!("test_infra-{platform}.o"));
    println!("cargo::rerun-if-changed={}", object.display());
    cc::Build::new().object(object).compile("test_infra");
}
