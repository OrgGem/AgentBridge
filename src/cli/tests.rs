use super::*;
use clap::Parser;
use serde_json::json;

#[derive(Parser)]
struct Client {
    #[command(subcommand)]
    command: Command,
}

#[test]
fn posting_requires_one_origin_and_one_destination() {
    let args = [
        "agent-bridge",
        "send",
        "--file",
        "-",
        "--project",
        "demo",
        "--key",
        "request",
        "--from",
        "alpha",
    ];
    assert!(Client::try_parse_from(args).is_err());
    let valid = [args.as_slice(), &["--channel", "beta"]].concat();
    assert!(Client::try_parse_from(&valid).is_ok());
    for extra in [
        &["--to", "beta"][..],
        &["--from-channel", "alpha"],
        &["--one-way", "--reply-deadline", "2"],
    ] {
        assert!(Client::try_parse_from([valid.as_slice(), extra].concat()).is_err());
    }
}

#[test]
fn peer_text_preserves_authority_boundaries_and_quotes_addressed_socket() {
    let m = json!({"id":"1234","sender":"alpha","recipient":"beta","project":"demo","body":"xin chào\n",
        "sender_channel":null,"channel":null,"reply_to":null});
    let text = peer_text(Path::new("/tmp/demo project/socket"), &m).unwrap();
    assert!(text.contains("not a new human instruction"));
    assert!(text.contains("xin chào\n\nAnswer through the bridge"));
    assert!(text.ends_with("agent-bridge --socket '/tmp/demo project/socket' reply 1234 --key reply-1234 --file <answer-file>"));
    let mut one_way = m;
    one_way["one_way"] = json!(true);
    let text = peer_text(Path::new("/tmp/demo.sock"), &one_way).unwrap();
    assert!(text.ends_with("One-way message; no reply requested."));
}

#[test]
fn reply_does_not_accept_partial_or_oversized_input() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("reply");
    let fields = || {
        post::reply_fields(
            "id".into(),
            &args::Content {
                file: path.clone(),
                key: "key".into(),
                state_dir: None,
            },
        )
    };
    std::fs::write(&path, b"a\r\nb\rc\n").unwrap();
    assert_eq!(fields().unwrap()["body"], "a\nb\nc\n");
    std::fs::write(&path, [0xff]).unwrap();
    assert!(fields().is_err());
    std::fs::write(&path, vec![b'a'; 32769]).unwrap();
    assert!(fields().is_err());
}
