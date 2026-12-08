//! Standard Webhooks signing and delivery to pinned public HTTPS endpoints.
use super::EventError;
use base64::{Engine, engine::general_purpose::STANDARD};
use hmac::{Hmac, Mac};
use reqwest::Url;
use reqwest::blocking::Client;
use reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use serde_json::Value;
use sha2::Sha256;
use std::io::{Read, Write};
use std::net::{IpAddr, SocketAddr, ToSocketAddrs};
use std::process::{Command, Stdio};
use std::time::Duration;
use wait_timeout::ChildExt;

const TIMEOUT: Duration = Duration::from_secs(10);
fn key_error() -> EventError {
    EventError::new(-32603, "keychain_unavailable")
}
fn callback_error() -> EventError {
    EventError::new(-32015, "callback_failed")
}
fn invalid_url() -> EventError {
    EventError::new(-32602, "invalid_callback_url")
}
pub(super) fn signing_key(s: &str) -> Result<Vec<u8>, EventError> {
    s.strip_prefix("whsec_")
        .filter(|_| s.len() <= 100)
        .and_then(|s| STANDARD.decode(s).ok())
        .filter(|v| (24..=64).contains(&v.len()))
        .ok_or_else(|| EventError::new(-32602, "invalid_signing_secret"))
}
pub(super) fn key_ref(s: &str) -> bool {
    let lowerhex = |s: &str, n: usize| {
        s.len() == n
            && s.bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
    };
    s.strip_prefix("sub_")
        .and_then(|s| s.split_once('_'))
        .is_some_and(|(id, random)| lowerhex(id, 64) && lowerhex(random, 16))
}
fn key_command(
    action: &str,
    reference: &str,
    secret: Option<&str>,
) -> Result<Option<String>, EventError> {
    if !cfg!(target_os = "macos") || !key_ref(reference) {
        return Err(key_error());
    }
    let (verb, extra) = match action {
        "put" => ("add-generic-password", " -U"),
        "get" => ("find-generic-password", ""),
        "delete" => ("delete-generic-password", ""),
        _ => return Err(key_error()),
    };
    let mut line = format!("{verb}{extra} -s agent-bridge.mcp-events -a {reference}");
    if let Some(secret) = secret {
        signing_key(secret)?;
        line.push_str(" -w ");
        line.push_str(secret);
    } else if action == "get" {
        line.push_str(" -w");
    }
    line.push('\n');
    let mut child = Command::new("/usr/bin/security")
        .arg("-i")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|_| key_error())?;
    let result = child
        .stdin
        .take()
        .ok_or_else(key_error)
        .and_then(|mut fd| fd.write_all(line.as_bytes()).map_err(|_| key_error()));
    if result.is_err() || !matches!(child.wait_timeout(TIMEOUT), Ok(Some(_))) {
        let _ = child.kill();
        let _ = child.wait();
        return Err(key_error());
    }
    let out = child.wait_with_output().map_err(|_| key_error())?;
    let diagnostic = String::from_utf8_lossy(&out.stderr);
    if action == "delete" && diagnostic.contains("could not be found") {
        return Ok(None);
    }
    if !out.status.success()
        || ["SecKeychain", "SecItem", "security:", "could not be found"]
            .iter()
            .any(|s| diagnostic.contains(s))
    {
        return Err(key_error());
    }
    if action == "get" {
        let value = std::str::from_utf8(&out.stdout)
            .map_err(|_| key_error())?
            .lines()
            .find(|s| s.starts_with("whsec_"))
            .ok_or_else(key_error)?;
        signing_key(value).map_err(|_| key_error())?;
        Ok(Some(value.to_owned()))
    } else {
        Ok(None)
    }
}
pub(super) fn put(reference: &str, secret: &str) -> Result<(), EventError> {
    key_command("put", reference, Some(secret)).map(|_| ())
}
pub(super) fn get(reference: &str) -> Result<String, EventError> {
    key_command("get", reference, None)?.ok_or_else(key_error)
}
pub(super) fn remove(reference: &str) -> Result<(), EventError> {
    key_command("delete", reference, None).map(|_| ())
}

fn parse_url(s: &str) -> Result<Url, EventError> {
    if s.len() > 4096
        || s.bytes().any(|b| b <= 32 || b == 127 || b == b'\\')
        || !s
            .get(..8)
            .is_some_and(|v| v.eq_ignore_ascii_case("https://"))
    {
        return Err(invalid_url());
    }
    let u = Url::parse(s).map_err(|_| invalid_url())?;
    let authority = s[8..].split(['/', '?', '#']).next().unwrap_or("");
    if authority.is_empty()
        || authority.contains('@')
        || u.scheme() != "https"
        || u.port_or_known_default() != Some(443)
        || u.host().is_none()
        || u.fragment().is_some()
    {
        return Err(invalid_url());
    }
    Ok(u)
}
pub(super) fn valid_url(s: &str) -> Result<(), EventError> {
    parse_url(s).map(|_| ())
}
fn public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            ip_network::Ipv4Network::from(ip).is_global()
                && !ip.is_multicast()
                && ip.octets()[..3] != [192, 88, 99]
        }
        IpAddr::V6(ip) => {
            let [a, b, ..] = ip.segments();
            // Use global unicast, excluding IPv4 tunnels, IETF protocol assignments
            // and the documentation prefixes. This also excludes mapped v4, NAT64,
            // local, multicast, discard-only and scoped link-local destinations.
            (a & 0xe000) == 0x2000
                && a != 0x2002
                && !(a == 0x2001 && (b < 0x200 || b == 0xdb8))
                && !(a == 0x3fff && b & 0xf000 == 0)
                && ip_network::Ipv6Network::from(ip).is_global()
        }
    }
}
fn select_ip(addrs: &[SocketAddr]) -> Result<SocketAddr, EventError> {
    if addrs.is_empty() || addrs.iter().any(|a| !public(a.ip()) || a.port() != 443) {
        return Err(EventError::new(-32015, "non_public_callback"));
    }
    Ok(addrs[0])
}
fn resolve(host: &str) -> Result<SocketAddr, EventError> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        return select_ip(&[SocketAddr::new(ip, 443)]);
    }
    // A stuck system resolver cannot block an event worker indefinitely.
    static RESOLVING: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    use std::sync::atomic::Ordering;
    if RESOLVING.fetch_add(1, Ordering::AcqRel) >= 8 {
        RESOLVING.fetch_sub(1, Ordering::Release);
        return Err(callback_error());
    }
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let name = host.to_owned();
    if std::thread::Builder::new()
        .name("mcp-webhook-dns".into())
        .spawn(move || {
            let result = (name.as_str(), 443)
                .to_socket_addrs()
                .map(|a| a.collect::<Vec<_>>());
            RESOLVING.fetch_sub(1, Ordering::Release);
            let _ = tx.send(result);
        })
        .is_err()
    {
        RESOLVING.fetch_sub(1, Ordering::Release);
        return Err(callback_error());
    }
    select_ip(
        &rx.recv_timeout(TIMEOUT)
            .map_err(|_| callback_error())?
            .map_err(|_| callback_error())?,
    )
}
fn signed_body(
    sid: &str,
    secret: &str,
    previous: Option<&str>,
    v: &Value,
    id: &str,
    time: i64,
) -> Result<(HeaderMap, Vec<u8>), EventError> {
    let mut sorted = v.clone();
    sorted.sort_all_objects();
    let body = serde_json::to_vec(&sorted).map_err(|_| callback_error())?;
    let stamp = time.to_string();
    let mut signatures = vec![];
    for key in std::iter::once(secret).chain(previous) {
        let mut mac =
            Hmac::<Sha256>::new_from_slice(&signing_key(key)?).map_err(|_| callback_error())?;
        for bytes in [id.as_bytes(), b".", stamp.as_bytes(), b".", &body] {
            mac.update(bytes);
        }
        signatures.push(format!(
            "v1,{}",
            STANDARD.encode(mac.finalize().into_bytes())
        ));
    }
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    let sig = signatures.join(" ");
    for (k, s) in [
        ("webhook-id", id),
        ("webhook-timestamp", stamp.as_str()),
        ("webhook-signature", sig.as_str()),
        ("x-mcp-subscription-id", sid),
    ] {
        headers.insert(
            HeaderName::from_static(k),
            HeaderValue::from_str(s).map_err(|_| callback_error())?,
        );
    }
    Ok((headers, body))
}
pub(super) fn signed(
    sid: &str,
    url: &str,
    secret: &str,
    previous: Option<&str>,
    value: &Value,
    event_id: &str,
) -> Result<(u16, Vec<u8>), EventError> {
    let url = parse_url(url)?;
    let host = url
        .host_str()
        .ok_or_else(invalid_url)?
        .trim_start_matches('[')
        .trim_end_matches(']');
    let addr = resolve(host)?;
    let (headers, body) = signed_body(
        sid,
        secret,
        previous,
        value,
        event_id,
        chrono::Utc::now().timestamp(),
    )?;
    post_pinned(&url, addr, headers, body)
}
fn post_pinned(
    url: &Url,
    addr: SocketAddr,
    headers: HeaderMap,
    body: Vec<u8>,
) -> Result<(u16, Vec<u8>), EventError> {
    let host = url
        .host_str()
        .ok_or_else(invalid_url)?
        .trim_start_matches('[')
        .trim_end_matches(']');
    let client = Client::builder()
        .no_proxy()
        .https_only(true)
        .http1_only()
        .resolve(host, addr)
        .retry(reqwest::retry::never())
        .redirect(reqwest::redirect::Policy::none())
        .timeout(TIMEOUT)
        .connect_timeout(TIMEOUT)
        .build()
        .map_err(|_| callback_error())?;
    let response = client
        .post(url.clone())
        .headers(headers)
        .body(body)
        .send()
        .map_err(|_| callback_error())?;
    let status = response.status().as_u16();
    let mut bytes = vec![];
    response
        .take(65537)
        .read_to_end(&mut bytes)
        .map_err(|_| callback_error())?;
    if bytes.len() > 65536 {
        return Err(EventError::new(-32015, "response_too_large"));
    }
    Ok((status, bytes))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn pinned_tls_rejects_untrusted_certificate_without_sending_a_webhook() {
        use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
        use rustls::{ServerConfig, ServerConnection};
        use std::net::TcpListener;
        use std::time::Instant;
        // Generate a one-use fixture certificate. The test never alters the host trust store.
        let dir = tempfile::tempdir().unwrap();
        let openssl = |args: &[&str]| {
            assert!(
                Command::new("openssl")
                    .args(args)
                    .current_dir(dir.path())
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status()
                    .expect("OpenSSL CLI for local TLS fixture")
                    .success()
            );
        };
        openssl(&[
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=delivery-fixture.invalid",
            "-keyout",
            "key.pem",
            "-outform",
            "DER",
            "-out",
            "cert.der",
        ]);
        openssl(&[
            "pkcs8", "-topk8", "-nocrypt", "-in", "key.pem", "-outform", "DER", "-out", "key.der",
        ]);
        let cert = CertificateDer::from(std::fs::read(dir.path().join("cert.der")).unwrap());
        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
            std::fs::read(dir.path().join("key.der")).unwrap(),
        ));
        let config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)
            .unwrap();
        let socket = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        socket.set_nonblocking(true).unwrap();
        let addr = socket.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let start = Instant::now();
            let mut conn = loop {
                match socket.accept() {
                    Ok((s, _)) => break s,
                    Err(e)
                        if e.kind() == std::io::ErrorKind::WouldBlock
                            && start.elapsed() < Duration::from_secs(5) =>
                    {
                        std::thread::sleep(Duration::from_millis(10))
                    }
                    other => panic!("TLS fixture never contacted: {other:?}"),
                }
            };
            conn.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let mut tls = ServerConnection::new(std::sync::Arc::new(config)).unwrap();
            assert!(tls.complete_io(&mut conn).is_err());
            assert_eq!(tls.server_name(), Some("delivery-fixture.invalid"));
            let mut application_byte = [0_u8; 1];
            assert!(!matches!(tls.reader().read(&mut application_byte), Ok(n) if n>0));
        });
        let url = Url::parse(&format!(
            "https://delivery-fixture.invalid:{}/callback",
            addr.port()
        ))
        .unwrap();
        assert!(
            matches!(post_pinned(&url,addr,HeaderMap::new(),b"test".to_vec()),Err(e) if e.reason=="callback_failed")
        );
        server.join().unwrap();
    }
    #[test]
    fn rejects_private_addresses_resolved_among_public_records() {
        let ok: SocketAddr = "8.8.8.8:443".parse().unwrap();
        assert!(select_ip(&[ok]).is_ok());
        for private in [
            "10.1.2.3",
            "192.168.0.10",
            "127.0.0.1",
            "169.254.169.254",
            "255.255.255.255",
            "224.0.0.1",
            "::1",
            "::ffff:127.0.0.1",
            "64:ff9b::7f00:0001",
            "2002:7f00:1::",
            "3fff::3",
            "ff0e::42",
        ] {
            assert!(
                select_ip(&[ok, SocketAddr::new(private.parse().unwrap(), 443)]).is_err(),
                "{private}"
            );
        }
    }
    #[test]
    fn signs_canonical_utf8_and_rejects_unsafe_urls() {
        for url in [
            "http://example.com/a",
            "https://u@example.com",
            "https://example.com:8443",
            "https://example.com#f",
            "https://@example.com",
            "https://example.com/\n",
            "https:\\\\example.com",
        ] {
            assert!(valid_url(url).is_err(), "{url:?}");
        }
        assert!(valid_url("https://example.com/callback?a=1").is_ok());
        let secret = format!("whsec_{}", STANDARD.encode([42; 32]));
        let data = serde_json::json!({"z":1,"a":"xin chào"});
        let (headers, bytes) = signed_body("sub_test", &secret, Some(&secret), &data, "evt_1", 42)
            .ok()
            .unwrap();
        assert_eq!(
            std::str::from_utf8(&bytes).unwrap(),
            r#"{"a":"xin chào","z":1}"#
        );
        let expected = "Q5qdb3WgNDK9bz2SX6z3cP4aog6757NKWr+HQUL371c=";
        assert_eq!(
            headers["webhook-signature"].to_str().unwrap(),
            format!("v1,{expected} v1,{expected}")
        );
    }
}
