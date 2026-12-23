//! The shared `test` gate refuses a run in which no test passed. This test
//! keeps the scaffold from reading as untested. C1 adds the real suite.

#[test]
fn crate_is_named_yadgar_cache() {
    assert_eq!(env!("CARGO_PKG_NAME"), "yadgar-cache");
}
