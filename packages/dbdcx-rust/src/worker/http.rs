//! HTTP through the host (worker contract, HTTP): requests start at once, waits suspend the task with status -2.

use super::abi::Error;
use super::task::{Suspend, Suspension};

#[cfg(target_arch = "wasm32")]
mod imports {
    #[link(wasm_import_module = "dbdcx:worker/http")]
    unsafe extern "C" {
        #[allow(clippy::too_many_arguments)]
        pub fn start(
            secret: u32,
            method_ptr: u32,
            method_len: u32,
            url_ptr: u32,
            url_len: u32,
            headers_ptr: u32,
            headers_len: u32,
            body_ptr: u32,
            body_len: u32,
        ) -> u64;
        pub fn ready(request: u32) -> i32;
        pub fn subscribe_response(request: u32) -> i32;
        pub fn body_ready(request: u32) -> i32;
        pub fn subscribe_body(request: u32) -> i32;
        pub fn pollable_drop(pollable: u32);
        pub fn take_response(
            request: u32,
            status_out: u32,
            headers_out: u32,
            headers_capacity: u32,
            headers_len_out: u32,
            body_pollable_out: u32,
        ) -> i32;
        pub fn read_body(request: u32, destination: u32, capacity: u32, bytes_read_out: u32) -> i32;
        #[link_name = "drop"]
        pub fn drop_request(request: u32);
    }
}

/// Native builds (unit tests, lints) have no host: every request fails.
#[cfg(not(target_arch = "wasm32"))]
#[allow(clippy::too_many_arguments, clippy::missing_safety_doc)]
mod imports {
    pub unsafe fn start(_: u32, _: u32, _: u32, _: u32, _: u32, _: u32, _: u32, _: u32, _: u32) -> u64 {
        u64::MAX
    }
    pub unsafe fn ready(_: u32) -> i32 {
        -1
    }
    pub unsafe fn subscribe_response(_: u32) -> i32 {
        -1
    }
    pub unsafe fn body_ready(_: u32) -> i32 {
        -1
    }
    pub unsafe fn subscribe_body(_: u32) -> i32 {
        -1
    }
    pub unsafe fn pollable_drop(_: u32) {}
    pub unsafe fn take_response(_: u32, _: u32, _: u32, _: u32, _: u32, _: u32) -> i32 {
        -1
    }
    pub unsafe fn read_body(_: u32, _: u32, _: u32, _: u32) -> i32 {
        -1
    }
    pub unsafe fn drop_request(_: u32) {}
}

const CHUNK: usize = 65_536;

/// The address of a local the host writes to; derived from `&mut`, so the write is allowed.
fn out_address<T>(value: &mut T) -> u32 {
    value as *mut T as usize as u32
}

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

/// The guest's ownership of a host request: dropping it releases the request, also on cancellation.
struct Started {
    id: u32,
    /// The host may read these until the request is dropped
    _buffers: (String, String, Vec<u8>, Vec<u8>),
}

impl Drop for Started {
    fn drop(&mut self) {
        // SAFETY: the id came from start and is dropped once
        unsafe { imports::drop_request(self.id) }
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
    // SAFETY: every range is a live buffer, kept alive by `Started` until the request is dropped
    let started = unsafe {
        imports::start(
            secret,
            method.as_ptr() as usize as u32,
            method.len() as u32,
            url.as_ptr() as usize as u32,
            url.len() as u32,
            packed.as_ptr() as usize as u32,
            packed.len() as u32,
            body.as_ptr() as usize as u32,
            body.len() as u32,
        )
    };
    match started {
        u64::MAX => return Err(Error::new("the HTTP request failed to start")),
        value if value == u64::MAX - 1 => return Err(Error::new("the HTTP request was denied")),
        value if value == u64::MAX - 2 => return Err(Error::new("no secret matches the HTTP request")),
        _ => {}
    }
    let id = started as u32;
    if id == 0 {
        return Err(Error::new("the host returned request id 0"));
    }
    let request = Started {
        id,
        _buffers: (method, url, packed, body),
    };

    // SAFETY (all imports below): the request is live and the out-pointers address locals of this task
    loop {
        match unsafe { imports::ready(request.id) } {
            1 => break,
            0 => wait(request.id, unsafe { imports::subscribe_response(request.id) }).await,
            _ => return Err(Error::new("the HTTP request failed")),
        }
    }
    let mut status = 0u16;
    let mut headers = vec![0u8; CHUNK];
    let mut headers_len = 0u32;
    let mut body_pollable = 0u32;
    let taken = unsafe {
        imports::take_response(
            request.id,
            out_address(&mut status),
            headers.as_mut_ptr() as usize as u32,
            headers.len() as u32,
            out_address(&mut headers_len),
            out_address(&mut body_pollable),
        )
    };
    if taken != 0 {
        return Err(Error::new("the HTTP response could not be taken"));
    }
    headers.truncate((headers_len as usize).min(CHUNK));
    headers.shrink_to_fit();
    // Waits subscribe to the body themselves
    unsafe { imports::pollable_drop(body_pollable) };
    Ok(ResponseStream {
        status,
        headers,
        request,
    })
}

impl ResponseStream {
    /// The next bytes of the body, at most 64 KiB; None at its end. Waits suspend the task with status -2.
    pub async fn next(&mut self) -> Result<Option<Vec<u8>>, Error> {
        let id = self.request.id;
        // SAFETY (all imports below): the request is live and the out-pointers address locals of this task
        loop {
            match unsafe { imports::body_ready(id) } {
                1 => break,
                0 => wait(id, unsafe { imports::subscribe_body(id) }).await,
                _ => return Err(Error::new("the HTTP body failed")),
            }
        }
        let mut piece = vec![0u8; CHUNK];
        let mut read = 0u32;
        let destination = piece.as_mut_ptr() as usize as u32;
        match unsafe { imports::read_body(id, destination, CHUNK as u32, out_address(&mut read)) } {
            0 => {
                piece.truncate(read as usize);
                Ok(Some(piece))
            }
            2 => Ok(None),
            _ => Err(Error::new("reading the HTTP body failed")),
        }
    }
}

/// Suspends with status -2 until the host resumes the task.
async fn wait(request: u32, pollable: i32) {
    Suspension::new(Suspend::Http { request }).await;
    if pollable >= 0 {
        // SAFETY: the pollable came from subscribe_*
        unsafe { imports::pollable_drop(pollable as u32) }
    }
}
