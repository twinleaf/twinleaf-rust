//! What `timeline!` refuses to compile, and what it says.

#[test]
fn a_timeline_refuses_each_mistake_saying_why() {
    trybuild::TestCases::new().compile_fail("tests/timeline/*.rs");
}
