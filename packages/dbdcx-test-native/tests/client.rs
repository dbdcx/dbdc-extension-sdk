//! The HTTP client of the native test host, against a server on the loopback interface.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::thread::JoinHandle;

use dbdcx_test_core::{HttpRequest, HttpResponse, Transport};
use dbdcx_test_native::client::HttpClient;

fn send(request: HttpRequest) -> HttpResponse {
    let tokio = tokio::runtime::Builder::new_current_thread().build().unwrap();
    tokio.block_on(HttpClient::default().send(request))
}

/// Answers one request; returns the URL of the server and the request it got.
fn serve(response: impl Into<Vec<u8>>) -> (String, JoinHandle<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let response = response.into();
    let server = std::thread::spawn(move || {
        let mut stream = BufReader::new(listener.accept().unwrap().0);
        let mut request = String::new();
        while !request.ends_with("\r\n\r\n") {
            stream.read_line(&mut request).unwrap();
        }
        let mut body = [0; 4];
        if request.starts_with("POST") {
            stream.read_exact(&mut body).unwrap();
        }
        stream.get_mut().write_all(&response).unwrap();
        request.to_lowercase() + &String::from_utf8_lossy(&body)
    });
    (url, server)
}

#[test]
fn grants_match_the_scheme_host_and_effective_port() {
    let client = HttpClient::for_origins(["https://Example.test.", "https://example.test:443"]).unwrap();
    let origins = client.allowed_origins().unwrap();
    assert_eq!(origins.len(), 1);
    assert_eq!(origins.first().unwrap().origin, "https://example.test:443");
    for url in [
        "http://example.test/",
        "https://example.test:444/",
        "https://example.test.evil/",
        "https://example.test@other.test/",
    ] {
        let request = HttpRequest {
            method: "GET".into(),
            url: url.into(),
            ..Default::default()
        };
        assert!(client.dispatch(request).is_err(), "{url}");
    }
}

#[test]
fn reject_invalid_origin_grants() {
    assert!(HttpClient::for_origins(Vec::<String>::new()).is_err());
    for origin in [
        "example.test",
        "ftp://example.test",
        "https://*.test",
        "http://user:pass@example.test",
        "https://example.test/path",
        "https://example.test?query",
        "https://example.test#fragment",
        "http://example.test:0",
        "http://example.test:65536",
        "http://example.test:port",
        "http://example.test:",
        "http://",
    ] {
        assert!(HttpClient::for_origins([origin]).is_err(), "{origin}");
    }
}

#[test]
fn scoped_requests_use_the_approved_host_header() {
    let (url, server) = serve("HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
    let client = HttpClient::for_origins([&url]).unwrap();
    let request = HttpRequest {
        method: "GET".into(),
        url: format!("{url}/file?part=2"),
        headers: vec![("Host".into(), "wrong.test".into())],
        ..Default::default()
    };
    let tokio = tokio::runtime::Builder::new_current_thread().build().unwrap();
    assert_eq!(tokio.block_on(client.dispatch(request).unwrap()).status, 200);
    let request = server.join().unwrap();
    assert!(
        request.contains(&format!("host: {}\r\n", url.strip_prefix("http://").unwrap())),
        "{request}"
    );
    assert!(!request.contains("wrong.test"));
}

#[test]
fn requests_and_responses_are_complete() {
    let (url, server) = serve("HTTP/1.1 422 No\r\nx-answer: b\r\ncontent-length: 3\r\nconnection: close\r\n\r\nbad");
    let response = send(HttpRequest {
        method: "POST".into(),
        url: url + "/path?q=1",
        headers: vec![("x-first".into(), "a".into()), ("x-empty".into(), String::new())],
        body: b"body".to_vec(),
    });
    assert_eq!((response.status, response.body.as_slice()), (422, b"bad".as_slice()));
    assert!(
        response.headers.contains(&("x-answer".into(), "b".into())),
        "{response:?}"
    );
    let request = server.join().unwrap();
    assert!(request.starts_with("post /path?q=1 http/1.1"), "{request}");
    assert!(
        request.contains("x-first: a\r\n") && request.contains("x-empty:"),
        "{request}"
    );
    assert!(request.ends_with("\r\n\r\nbody"), "{request}");
}

#[test]
fn responses_can_be_large() {
    let length = 20 * 1024 * 1024;
    let mut response = format!("HTTP/1.1 200 OK\r\ncontent-length: {length}\r\nconnection: close\r\n\r\n").into_bytes();
    response.resize(response.len() + length, b'x');
    let (url, server) = serve(response);
    let response = send(HttpRequest {
        method: "GET".into(),
        url,
        ..HttpRequest::default()
    });
    assert_eq!((response.status, response.body.len()), (200, length));
    server.join().unwrap();
}

#[test]
fn redirects_are_not_followed() {
    let (url, server) =
        serve("HTTP/1.1 302 Found\r\nlocation: /other\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
    let get = |url: String| HttpRequest {
        method: "GET".into(),
        url,
        ..HttpRequest::default()
    };
    assert_eq!(send(get(url.clone())).status, 302);
    server.join().unwrap();

    // Nothing listens anymore
    assert_eq!(send(get(url)).status, 599);
}
