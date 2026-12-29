// Reads a tracked file of its package at run time; nextest starts it in the package's directory.
#[test]
fn reads_greeting() {
    let text = std::fs::read_to_string("data/greeting.txt").unwrap();
    assert_eq!(text.trim(), "hello");
}
