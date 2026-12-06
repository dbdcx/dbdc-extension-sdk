//! The HTTP client of the native test host, against a server on the loopback interface.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::thread::JoinHandle;

use dbdcx_test_core::{HttpRequest, HttpResponse, Transport};
use dbdcx_test_native::client::HttpClient;

fn send(request: HttpRequest) -> HttpResponse {
    let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
    runtime.block_on(HttpClient::default().send(request))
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

fn packed(name: &str, value: &str) -> Vec<u8> {
    let lengths = [name.len() as u32, value.len() as u32].map(u32::to_le_bytes).concat();
    [&lengths, name.as_bytes(), value.as_bytes()].concat()
}

#[test]
fn requests_and_responses_are_complete() {
    let (url, server) = serve("HTTP/1.1 422 No\r\nx-answer: b\r\ncontent-length: 3\r\nconnection: close\r\n\r\nbad");
    let response = send(HttpRequest {
        method: "POST".into(),
        url: url + "/path?q=1",
        headers: [packed("x-first", "a"), packed("x-empty", "")].concat(),
        body: b"body".to_vec(),
        secret: 0,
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
    let get = |url: String, secret| HttpRequest {
        method: "GET".into(),
        url,
        secret,
        ..HttpRequest::default()
    };
    assert_eq!(send(get(url.clone(), 0)).status, 302);
    server.join().unwrap();

    // Nothing listens anymore; and the client must not send a request without the credentials it should have
    assert_eq!(send(get(url.clone(), 0)).status, 599);
    let refused = send(get(url, 1));
    assert_eq!(refused.status, 599);
    assert!(String::from_utf8_lossy(&refused.body).contains("applies no secrets"));
}
