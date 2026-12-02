use std::net::TcpListener;
use std::sync::OnceLock;

unsafe extern "C" {
    fn test_infra_initialize();
}

/// Verify that the test process may create local TCP sockets.
pub fn check_test_env() {
    static CHECKED: OnceLock<()> = OnceLock::new();
    CHECKED.get_or_init(|| {
        TcpListener::bind("127.0.0.1:0").unwrap_or_else(|error| {
            panic!("tests require permission to create local TCP sockets: {error}")
        });
    });
}

/// Initialize the test infrastructure once for this process.
pub fn initialize() {
    check_test_env();
    unsafe { test_infra_initialize() }
}
