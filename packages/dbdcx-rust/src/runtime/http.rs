//! HTTP through the host (runtime contract, HTTP): requests start at once, and a call that needs a response waits for
//! it.

use super::{Error, task};
use crate::bindings::dbdcx::runtime::http::{self, BodyState, ResponseState, StartError};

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
    /// Names may repeat.
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

/// The guest's ownership of a host request: dropping it closes the request, also when the call is canceled.
struct Started {
    id: u32,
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
    /// Names may repeat.
    pub headers: Vec<(String, String)>,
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
    respond(Started { id }).await
}

/// Waits for the status and the headers of the response.
async fn respond(request: Started) -> Result<ResponseStream, Error> {
    loop {
        match http::get_response(request.id) {
            ResponseState::Pending => task::wait_for_http(request.id).await,
            ResponseState::Ready(response) => {
                return Ok(ResponseStream {
                    status: response.status,
                    headers: response.headers,
                    request,
                });
            }
            ResponseState::Failed => return Err(Error::new("the HTTP request failed")),
        }
    }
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
        body: (!body.is_empty()).then_some(body),
        secret: (secret != 0).then_some(secret),
    });
    match started {
        Ok(id) => Ok(Started { id }),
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
            match http::read_body(id) {
                BodyState::Pending => task::wait_for_http(id).await,
                BodyState::Read(piece) => return Ok(Some(piece)),
                BodyState::End => return Ok(None),
                BodyState::Failed => return Err(Error::new("reading the HTTP body failed")),
            }
        }
    }
}
