//! HTTP through the host (worker contract, HTTP): requests start at once, waits suspend the task with status -2.

use super::abi::Error;
use super::task::{Suspend, Suspension};

/// The imports of `dbdcx:worker/http`. Those that get addresses are wrapped, the others are safe as they are.
#[cfg(target_arch = "wasm32")]
#[allow(unsafe_code, reason = "the host gets addresses")]
mod host {
    use super::{Buffers, Head, Started};

    mod imports {
        #[link(wasm_import_module = "dbdcx:worker/http")]
        unsafe extern "C" {
            #[allow(clippy::too_many_arguments)]
            pub fn start(
                secret: u32,
                method: *const u8,
                method_len: usize,
                url: *const u8,
                url_len: usize,
                headers: *const u8,
                headers_len: usize,
                body: *const u8,
                body_len: usize,
            ) -> u64;
            pub fn take_response(
                request: u32,
                status_out: &mut u16,
                headers_out: *mut u8,
                headers_capacity: usize,
                headers_len_out: &mut u32,
                body_pollable_out: &mut u32,
            ) -> i32;
            pub fn read_body(request: u32, destination: *mut u8, capacity: usize, bytes_read_out: &mut u32) -> i32;
        }
    }

    #[link(wasm_import_module = "dbdcx:worker/http")]
    unsafe extern "C" {
        pub safe fn ready(request: u32) -> i32;
        pub safe fn subscribe_response(request: u32) -> i32;
        pub safe fn body_ready(request: u32) -> i32;
        pub safe fn subscribe_body(request: u32) -> i32;
        pub safe fn pollable_drop(pollable: u32);
        #[link_name = "drop"]
        pub safe fn drop_request(request: u32);
    }

    /// The started request, or what `start` returned instead of an id.
    pub fn start(secret: u32, buffers: Buffers) -> Result<Started, u64> {
        let Buffers {
            method,
            url,
            headers,
            body,
        } = &buffers;
        // SAFETY: the host only reads the ranges, and `Started` keeps them until the request is dropped
        let started = unsafe {
            imports::start(
                secret,
                method.as_ptr(),
                method.len(),
                url.as_ptr(),
                url.len(),
                headers.as_ptr(),
                headers.len(),
                body.as_ptr(),
                body.len(),
            )
        };
        match started as u32 {
            id if started < u64::MAX - 2 && id != 0 => Ok(Started { id, _buffers: buffers }),
            _ => Err(started),
        }
    }

    /// Writes the packed headers into `headers`.
    pub fn take_response(request: u32, headers: &mut [u8]) -> Result<Head, i32> {
        let mut head = Head::default();
        // SAFETY: the host writes at most `headers.len()` bytes of headers
        let status = unsafe {
            imports::take_response(
                request,
                &mut head.status,
                headers.as_mut_ptr(),
                headers.len(),
                &mut head.headers_len,
                &mut head.body_pollable,
            )
        };
        if status == 0 { Ok(head) } else { Err(status) }
    }

    /// The bytes that were read into `destination`, or None at the end of the body.
    pub fn read_body(request: u32, destination: &mut [u8]) -> Result<Option<usize>, i32> {
        let mut read = 0;
        // SAFETY: the host writes at most `destination.len()` bytes
        match unsafe { imports::read_body(request, destination.as_mut_ptr(), destination.len(), &mut read) } {
            0 => Ok(Some(read as usize)),
            2 => Ok(None),
            status => Err(status),
        }
    }
}

/// Native builds (unit tests, lints) have no host: every request fails.
#[cfg(not(target_arch = "wasm32"))]
mod host {
    use super::{Buffers, Head, Started};

    pub fn start(_: u32, _: Buffers) -> Result<Started, u64> {
        Err(u64::MAX)
    }
    pub fn ready(_: u32) -> i32 {
        -1
    }
    pub fn subscribe_response(_: u32) -> i32 {
        -1
    }
    pub fn body_ready(_: u32) -> i32 {
        -1
    }
    pub fn subscribe_body(_: u32) -> i32 {
        -1
    }
    pub fn pollable_drop(_: u32) {}
    pub fn drop_request(_: u32) {}
    pub fn take_response(_: u32, _: &mut [u8]) -> Result<Head, i32> {
        Err(-1)
    }
    pub fn read_body(_: u32, _: &mut [u8]) -> Result<Option<usize>, i32> {
        Err(-1)
    }
}

const CHUNK: usize = 65_536;

/// An HTTP request to send through the host.
#[derive(Clone, Debug, Default)]
pub struct Request {
    pub method: String,
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    /// A secret binding of the call site, or 0 for none; the host applies the secret.
    pub secret: u32,
}

impl Request {
    pub fn get(url: impl Into<String>) -> Self {
        Self {
            method: "GET".into(),
            url: url.into(),
            ..Self::default()
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Response {
    pub status: u16,
    /// Packed headers: `u32 name_len, u32 value_len, name, value` per entry.
    pub headers: Vec<u8>,
    pub body: Vec<u8>,
}

/// What the host may read until the request is dropped.
#[cfg_attr(not(target_arch = "wasm32"), allow(dead_code))]
struct Buffers {
    method: String,
    url: String,
    headers: Vec<u8>,
    body: Vec<u8>,
}

/// What `take_response` returns besides the headers.
#[derive(Default)]
struct Head {
    status: u16,
    headers_len: u32,
    body_pollable: u32,
}

/// The guest's ownership of a host request: dropping it releases the request, also on cancellation.
struct Started {
    id: u32,
    _buffers: Buffers,
}

impl Drop for Started {
    fn drop(&mut self) {
        host::drop_request(self.id)
    }
}

/// A response whose body is read piece by piece, so it need not fit into the heap. Dropping it ends the request.
pub struct ResponseStream {
    pub status: u16,
    /// Packed headers, like [`Response::headers`]
    pub headers: Vec<u8>,
    request: Started,
}

/// Sends a request and reads the whole response; every wait suspends the task with status -2.
pub async fn send(request: Request) -> Result<Response, Error> {
    let mut stream = open(request).await?;
    let mut body = Vec::new();
    while let Some(piece) = stream.next().await? {
        body.extend_from_slice(&piece);
    }
    Ok(Response {
        status: stream.status,
        headers: std::mem::take(&mut stream.headers),
        body,
    })
}

/// Sends a request and waits for the status and the headers of the response.
pub async fn open(request: Request) -> Result<ResponseStream, Error> {
    let Request {
        method,
        url,
        headers,
        body,
        secret,
    } = request;
    let mut packed = Vec::new();
    for (name, value) in &headers {
        packed.extend((name.len() as u32).to_le_bytes());
        packed.extend((value.len() as u32).to_le_bytes());
        packed.extend(name.as_bytes());
        packed.extend(value.as_bytes());
    }
    let buffers = Buffers {
        method,
        url,
        headers: packed,
        body,
    };
    let request = host::start(secret, buffers).map_err(|started| {
        Error::new(match started {
            0 => "the host returned request id 0",
            value if value == u64::MAX - 1 => "the HTTP request was denied",
            value if value == u64::MAX - 2 => "no secret matches the HTTP request",
            _ => "the HTTP request failed to start",
        })
    })?;
    loop {
        match host::ready(request.id) {
            1 => break,
            0 => wait(request.id, host::subscribe_response(request.id)).await,
            _ => return Err(Error::new("the HTTP request failed")),
        }
    }
    let mut headers = vec![0u8; CHUNK];
    let head = host::take_response(request.id, &mut headers)
        .map_err(|_| Error::new("the HTTP response could not be taken"))?;
    headers.truncate(head.headers_len as usize);
    headers.shrink_to_fit();
    // Waits subscribe to the body themselves
    host::pollable_drop(head.body_pollable);
    Ok(ResponseStream {
        status: head.status,
        headers,
        request,
    })
}

impl ResponseStream {
    /// The next bytes of the body, at most 64 KiB; None at its end. Waits suspend the task with status -2.
    pub async fn next(&mut self) -> Result<Option<Vec<u8>>, Error> {
        let id = self.request.id;
        loop {
            match host::body_ready(id) {
                1 => break,
                0 => wait(id, host::subscribe_body(id)).await,
                _ => return Err(Error::new("the HTTP body failed")),
            }
        }
        let mut piece = vec![0u8; CHUNK];
        let read = host::read_body(id, &mut piece).map_err(|_| Error::new("reading the HTTP body failed"))?;
        Ok(read.map(|length| {
            piece.truncate(length);
            piece
        }))
    }
}

/// Suspends with status -2 until the host resumes the task.
async fn wait(request: u32, pollable: i32) {
    Suspension::new(Suspend::Http { request }).await;
    if pollable >= 0 {
        host::pollable_drop(pollable as u32)
    }
}
