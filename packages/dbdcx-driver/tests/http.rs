//! A loopback server that requires two concurrent requests. No external service is contacted.

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::Command;
use std::time::{Duration, Instant};
use std::{env, fs, thread};

use dbdcx_driver::{Argument, Backend, Call, Extension, HttpClient, Kind};
use dbdcx_test_core::functions::string_output;

fn server(check: impl FnOnce(&str)) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let worker = thread::spawn(move || {
        let first = listener.accept().unwrap().0;
        // Bound the wait so a blocking C++ callback cannot hang the test.
        listener.set_nonblocking(true).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        let second = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock && Instant::now() < deadline => {
                    thread::sleep(Duration::from_millis(5));
                }
                Err(e) => panic!("expected a second concurrent request: {e}"),
            }
        };
        let requests = [first, second].map(|stream| {
            // On macOS an accepted socket inherits the listener's nonblocking mode.
            stream.set_nonblocking(false).unwrap();
            stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
            let mut reader = BufReader::new(&stream);
            let mut request = String::new();
            while !request.ends_with("\r\n\r\n") {
                assert_ne!(reader.read_line(&mut request).unwrap(), 0);
            }
            let path = request.split_whitespace().nth(1).unwrap();
            (stream, path.strip_prefix('/').unwrap().to_owned())
        });
        for (mut stream, body) in requests {
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nAccess-Control-Allow-Origin: *\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        }
    });
    check(&origin);
    worker.join().unwrap();
}

fn component() -> String {
    env::var("HTTP_WASM").unwrap()
}

#[test]
fn rust_grants_are_per_call() {
    let extension = Extension::load_file(component()).unwrap();
    let mut call = Call::new(Kind::Table, "fetch_pair");
    server(|origin| {
        call.arguments = vec![Argument::Text(origin.into())];
        if !matches!(extension.backend(), Backend::Wasmtime) {
            let error = extension.run(&call, &HttpClient::default()).unwrap_err();
            assert!(error.0.contains("explicit HTTP origins"), "{error}");
        }
        assert!(extension.run(&call, &()).is_err());
        let client = HttpClient::for_origins([origin]).unwrap();
        let output = extension.run(&call, &client).unwrap();
        assert_eq!(
            string_output(&output.outputs()[0]).unwrap(),
            [Some("firstsecond".into())]
        );
    });
    server(|origin| {
        call.arguments = vec![Argument::Text(origin.into())];
        let wrong_port = HttpClient::for_origins(["http://127.0.0.1:1"]).unwrap();
        assert!(extension.run(&call, &wrong_port).is_err());
        assert!(extension.run(&call, &()).is_err());
        let client = HttpClient::for_origins([origin]).unwrap();
        extension.run(&call, &client).unwrap();
    });
}

#[test]
fn cpp_uses_the_concurrent_client() {
    for mode in ["native", "scoped"] {
        server(|origin| {
            let status = Command::new(env::var("HTTP_CPP").unwrap())
                .args([component().as_str(), origin, mode])
                .status()
                .unwrap();
            assert!(status.success());
        });
    }
}

#[test]
fn cli_allows_explicit_origins() {
    server(|origin| {
        let case = PathBuf::from(env::var_os("TEST_TMPDIR").unwrap()).join("http.json");
        fs::write(
            &case,
            format!(r#"{{"function":"fetch_pair","arguments":["{origin}"]}}"#),
        )
        .unwrap();
        let result = Command::new(env::var("CLI").unwrap())
            .arg("run")
            .arg(component())
            .arg("--case")
            .arg(case)
            .args(["--allow-http", origin, "--allow-http", "http://127.0.0.1:1"])
            .output()
            .unwrap();
        assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
        assert!(String::from_utf8(result.stdout).unwrap().contains("firstsecond"));
    });
}
