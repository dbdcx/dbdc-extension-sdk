//! HTTP through the host (runtime contract, HTTP): requests start at once, and a call that needs a response waits for
//! it.

use super::{Error, task};
use crate::bindings::dbdcx::runtime::http::{self, BodyState, ResponseState, StartError};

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

/// The guest's ownership of a host request: dropping it closes the request, also when the call is canceled.
struct Started {
    id: u32,
    /// The host may read it until the request is closed
    _body: Vec<u8>,
}

impl Drop for Started {
    fn drop(&mut self) {
        // 0 once it is handed over
        if self.id != 0 {
            http::close(self.id)
        }
    }
}

/// A response whose body is read piece by piece, so it need not fit into the heap. Dropping it ends the request.
pub struct ResponseStream {
    pub status: u16,
    /// Packed headers, like [`Response::headers`]
    pub headers: Vec<u8>,
    request: Started,
}

/// Sends a request and reads the whole response.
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
    respond(start(request)?).await
}

/// Takes over a response that [`ResponseStream::hand_over`] gave up, also on another instance.
pub async fn adopt(id: u32) -> Result<ResponseStream, Error> {
    respond(Started { id, _body: Vec::new() }).await
}

/// Waits for the status and the headers of the response.
async fn respond(request: Started) -> Result<ResponseStream, Error> {
    let (response, mut headers) = loop {
        let mut headers = vec![0u8; CHUNK];
        match http::get_response(request.id, task::buffer_mut(&mut headers)?) {
            ResponseState::Pending => {
                // Many calls wait at the same time: they keep no buffers
                drop(headers);
                task::wait_for_http(request.id).await
            }
            ResponseState::Ready(response) => break (response, headers),
            ResponseState::Failed => return Err(Error::new("the HTTP request failed")),
        }
    };
    headers.truncate(response.headers_length as usize);
    headers.shrink_to_fit();
    Ok(ResponseStream {
        status: response.status,
        headers,
        request,
    })
}

fn start(request: Request) -> Result<Started, Error> {
    let Request {
        method,
        url,
        headers,
        body,
        secret,
    } = request;
    let started = http::start(&http::Request {
        method,
        url,
        headers,
        body: (!body.is_empty()).then(|| task::buffer(&body)).transpose()?,
        secret: (secret != 0).then_some(secret),
    });
    match started {
        Ok(id) => Ok(Started { id, _body: body }),
        Err(StartError::Failed) => Err(Error::new("the HTTP request failed to start")),
        Err(StartError::Denied) => Err(Error::new("the HTTP request was denied")),
        Err(StartError::NoSecret) => Err(Error::new("no secret matches the HTTP request")),
    }
}

impl ResponseStream {
    /// Gives the response up, e.g. to hand it to a worker in a morsel: the id of its request, which
    /// [`HostContext::adopt_response`](crate::functions::HostContext::adopt_response) takes over, also on another
    /// instance. This one neither reads nor closes it anymore.
    pub fn hand_over(mut self) -> u32 {
        std::mem::replace(&mut self.request.id, 0)
    }

    /// The next bytes of the body, at most 64 KiB; None at its end.
    pub async fn next(&mut self) -> Result<Option<Vec<u8>>, Error> {
        let id = self.request.id;
        loop {
            let mut piece = vec![0u8; CHUNK];
            match http::read_body(id, task::buffer_mut(&mut piece)?) {
                BodyState::Pending => {
                    drop(piece);
                    task::wait_for_http(id).await
                }
                BodyState::Read(length) => {
                    piece.truncate(length as usize);
                    return Ok(Some(piece));
                }
                BodyState::End => return Ok(None),
                BodyState::Failed => return Err(Error::new("reading the HTTP body failed")),
            }
        }
    }
}
