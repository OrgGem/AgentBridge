use super::*;
use std::io::{BufReader, Cursor};
use std::os::unix::net::UnixListener;
use std::thread;

fn status_call() -> Value {
    json!({"jsonrpc":"2.0","id":"status","method":"tools/call","params":{"name":"bridge_status"}})
}

#[test]
fn only_status_pings_the_socket_and_projects_public_fields() {
    for (answer, expected) in [
        (
            "{\"result\":{\"instance\":\"example\",\"private\":true}}\n",
            "ready",
        ),
        ("invalid json\n", "degraded"),
        ("", "degraded"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("broker.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut frame = String::new();
            BufReader::new(&stream).read_line(&mut frame).unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&frame).unwrap(),
                json!({"op":"ping"})
            );
            stream.write_all(answer.as_bytes()).unwrap();
        });
        let reply = handle(&status_call(), &path, None).unwrap();
        server.join().unwrap();
        let result = &reply["result"];
        let payload = &result["structuredContent"];
        assert_eq!(payload["data"]["daemon_status"], expected);
        assert_eq!(payload["data"]["enabled_tools"], json!(["bridge_status"]));
        assert_eq!(payload["data"]["writes_enabled"], false);
        assert!(payload["data"].get("private").is_none());
        assert_eq!(
            serde_json::from_str::<Value>(result["content"][0]["text"].as_str().unwrap()).unwrap(),
            *payload
        );
    }
}

#[test]
fn stdio_negotiates_skips_notifications_and_recovers_from_oversized_frames() {
    let mut input = vec![b'a'; MAX_BODY + 30];
    input.extend_from_slice(b"\nnot-json\n");
    let requests = [
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}),
        json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
        json!({"jsonrpc":"2.0","id":2,"method":"tools/list"}),
        json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"bridge_message_send"}}),
        status_call(),
    ];
    for request in requests {
        writeln!(input, "{request}").unwrap();
    }
    let mut out = Vec::new();
    let dir = tempfile::tempdir().unwrap();
    stdio(
        &dir.path().join("absent.sock"),
        None,
        Cursor::new(input),
        &mut out,
    )
    .unwrap();
    let lines: Vec<Value> = BufReader::new(out.as_slice())
        .lines()
        .map(|v| serde_json::from_str(&v.unwrap()).unwrap())
        .collect();
    assert_eq!(lines.len(), 6);
    assert_eq!(lines[0]["error"]["code"], -32600);
    assert_eq!(lines[1]["error"]["code"], -32700);
    assert_eq!(lines[2]["result"]["protocolVersion"], "2025-06-18");
    assert_eq!(lines[3]["result"]["tools"], *TOOLS);
    assert_eq!(lines[4]["error"]["code"], -32602);
    assert_eq!(
        lines[5]["result"]["structuredContent"]["data"]["daemon_status"],
        "unreachable"
    );
}
