use super::{MAX_BODY, VERSIONS, error, handle};
use serde_json::{Value, json};
use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

const MAX_HEADER: usize = 16 * 1024;
const TIMEOUT: Duration = Duration::from_secs(10);

fn reply(stream: &mut TcpStream, status: u16, payload: Option<Value>) -> io::Result<()> {
    let reason = match status {
        200 => "OK",
        202 => "Accepted",
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        406 => "Not Acceptable",
        408 => "Request Timeout",
        411 => "Length Required",
        413 => "Content Too Large",
        431 => "Request Header Fields Too Large",
        _ => "Error",
    };
    let body = payload.as_ref().map(Value::to_string).unwrap_or_default();
    write!(
        stream,
        "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    )?;
    if payload.is_some() {
        stream.write_all(b"Content-Type: application/json\r\n")?
    }
    if status == 405 {
        stream.write_all(b"Allow: POST\r\n")?
    }
    stream.write_all(b"\r\n")?;
    stream.write_all(body.as_bytes())
}
fn reject(stream: &mut TcpStream, status: u16, code: i32, message: &str) -> io::Result<()> {
    reply(stream, status, Some(error(&Value::Null, code, message)))
}
fn read(stream: &mut TcpStream, buf: &mut [u8], until: Instant) -> io::Result<usize> {
    let left = until
        .checked_duration_since(Instant::now())
        .filter(|d| !d.is_zero())
        .ok_or(io::ErrorKind::TimedOut)?;
    stream.set_read_timeout(Some(left))?;
    stream.read(buf)
}
fn respond(mut stream: TcpStream, path: &Path, origins: &[String]) -> io::Result<()> {
    let deadline = Instant::now() + TIMEOUT;
    stream.set_write_timeout(Some(TIMEOUT))?;
    let mut bytes = Vec::with_capacity(4096);
    let mut chunk = [0u8; 4096];
    let used = loop {
        if let Some(start) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
            break start + 4;
        }
        if bytes.len() >= MAX_HEADER {
            return reply(&mut stream, 431, None);
        }
        match read(&mut stream, &mut chunk, deadline) {
            Ok(0) => return Ok(()),
            Ok(n) => bytes.extend_from_slice(&chunk[..n]),
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
                ) =>
            {
                return reply(&mut stream, 408, None);
            }
            Err(e) => return Err(e),
        }
    };
    if used > MAX_HEADER {
        return reply(&mut stream, 431, None);
    }
    let mut headers = [httparse::EMPTY_HEADER; 64];
    let mut req = httparse::Request::new(&mut headers);
    if !matches!(req.parse(&bytes[..used]), Ok(httparse::Status::Complete(_))) {
        return reject(&mut stream, 400, -32600, "Invalid HTTP request");
    }
    if req.path.and_then(|u| u.split('?').next()) != Some("/mcp") {
        return reply(&mut stream, 404, None);
    }
    let get = |name: &str| -> std::result::Result<Option<&str>, ()> {
        let mut found = req
            .headers
            .iter()
            .filter(|h| h.name.eq_ignore_ascii_case(name));
        let value = found
            .next()
            .map(|h| std::str::from_utf8(h.value))
            .transpose()
            .map_err(|_| ())?;
        if found.next().is_some() {
            return Err(());
        }
        Ok(value)
    };
    match get("Origin") {
        Ok(None) => (),
        Ok(Some(o)) if origins.iter().any(|v| v == o) => (),
        _ => return reject(&mut stream, 403, -32600, "Origin not allowed"),
    }
    if req.method != Some("POST") {
        return reply(&mut stream, 405, None);
    }
    match get("Accept") {
        Ok(None | Some("")) => (),
        Ok(Some(a))
            if ["application/json", "text/event-stream", "*/*"]
                .iter()
                .any(|s| a.contains(s)) => {}
        _ => {
            return reject(
                &mut stream,
                406,
                -32600,
                "Accept must allow application/json",
            );
        }
    }
    if req
        .headers
        .iter()
        .any(|h| h.name.eq_ignore_ascii_case("Transfer-Encoding"))
    {
        return reject(&mut stream, 411, -32600, "Content-Length required");
    }
    let length = match get("Content-Length") {
        Ok(Some(v)) if v.bytes().all(|b| b.is_ascii_digit()) && !v.is_empty() => {
            match v.parse::<usize>() {
                Ok(n) if n <= MAX_BODY => n,
                _ => return reject(&mut stream, 413, -32600, "Request too large"),
            }
        }
        Ok(Some(v)) if v.starts_with('-') => {
            return reject(&mut stream, 413, -32600, "Request too large");
        }
        _ => return reject(&mut stream, 411, -32600, "Content-Length required"),
    };
    let version = match get("MCP-Protocol-Version") {
        Ok(v) => v.map(str::to_owned),
        Err(()) => return reject(&mut stream, 400, -32600, "Invalid MCP-Protocol-Version"),
    };
    if matches!(get("Expect"),Ok(Some(v))if v.eq_ignore_ascii_case("100-continue")) {
        stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n")?;
    }
    let mut body = bytes.split_off(used);
    body.truncate(length);
    while body.len() < length {
        let n = (length - body.len()).min(chunk.len());
        match read(&mut stream, &mut chunk[..n], deadline) {
            Ok(0) => return reject(&mut stream, 400, -32700, "Parse error"),
            Ok(n) => body.extend_from_slice(&chunk[..n]),
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
                ) =>
            {
                return reply(&mut stream, 408, None);
            }
            Err(e) => return Err(e),
        }
    }
    let message: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(_) => return reject(&mut stream, 400, -32700, "Parse error"),
    };
    if let Some(version) =
        version.filter(|v| message["method"] != "initialize" && !VERSIONS.contains(&v.as_str()))
    {
        return reject(
            &mut stream,
            400,
            -32600,
            &format!("Unsupported MCP-Protocol-Version: {version}"),
        );
    }
    match handle(&message, path, None) {
        None => reply(&mut stream, 202, None),
        Some(response) => reply(
            &mut stream,
            if response["id"].is_null() && response.get("error").is_some() {
                400
            } else {
                200
            },
            Some(response),
        ),
    }
}

pub(super) fn serve(path: PathBuf, port: u16, mut origins: Vec<String>) -> Result<(), String> {
    let listener = TcpListener::bind(("127.0.0.1", port)).map_err(|e| e.to_string())?;
    let port = listener.local_addr().map_err(|e| e.to_string())?.port();
    origins.push(format!("http://localhost:{port}"));
    origins.push(format!("http://127.0.0.1:{port}"));
    writeln!(
        io::stdout().lock(),
        "{}",
        json!({"mcp":format!("http://127.0.0.1:{port}/mcp")})
    )
    .and_then(|_| io::stdout().flush())
    .map_err(|e| e.to_string())?;
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                for client in listener.incoming() {
                    match client {
                        Ok(stream) => {
                            let _ = respond(stream, &path, &origins);
                        }
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        Err(_) => break,
                    }
                }
            });
        }
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn exchange(request: &str) -> String {
        let server = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let mut caller = TcpStream::connect(server.local_addr().unwrap()).unwrap();
        let (handler, _) = server.accept().unwrap();
        let task = std::thread::spawn(move || {
            respond(
                handler,
                Path::new("/unused"),
                &["https://client.example".into()],
            )
        });
        caller.write_all(request.as_bytes()).unwrap();
        caller.shutdown(std::net::Shutdown::Write).unwrap();
        let mut out = String::new();
        caller.read_to_string(&mut out).unwrap();
        task.join().unwrap().unwrap();
        out
    }
    #[test]
    fn http_rejects_ambiguous_framing_and_origins_before_dispatch() {
        for (headers, status) in [
            ("Origin: https://other.example\r\n", "403"),
            (
                "Origin: https://client.example\r\nOrigin: https://client.example\r\n",
                "403",
            ),
            ("Content-Length: 42\r\n", "411"),
            ("Transfer-Encoding: chunked\r\n", "411"),
        ] {
            let req = format!("POST /mcp HTTP/1.1\r\n{headers}Content-Length: 0\r\n\r\n");
            assert!(exchange(&req).starts_with(&format!("HTTP/1.1 {status} ")));
        }
        assert!(
            exchange("POST /mcp HTTP/1.1\r\nContent-Length: 1048577\r\n\r\n")
                .starts_with("HTTP/1.1 413 ")
        );
        let msg = r#"{"jsonrpc":"2.0","id":7,"method":"ping"}"#;
        let reply = exchange(&format!(
            "POST /mcp?x=1 HTTP/1.1\r\nOrigin: https://client.example\r\nContent-Length: {}\r\n\r\n{msg}",
            msg.len()
        ));
        assert!(reply.starts_with("HTTP/1.1 200 "));
        assert_eq!(
            serde_json::from_str::<Value>(reply.split_once("\r\n\r\n").unwrap().1).unwrap()["result"],
            json!({})
        );
    }
}
