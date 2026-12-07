//! The host side of `dbdcx:runtime/http`, independent of how requests are sent.
//!
//! The imports of the extension record requests here; the host takes the started requests, sends them however it can
//! (tokio, fetch) and completes them here. The guest sees a request as ready once it is completed.

use std::collections::{HashMap, VecDeque};

use crate::canonical::{Layout, Lower, align_to, lift_list, lift_string};
use crate::{Heap, Result};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HttpRequest {
    pub method: String,
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    /// The secret binding to apply
    pub secret: Option<u32>,
}

/// The `request` of `start` as core values: every field in order, options with their case first.
#[derive(Clone, Copy, Debug)]
pub struct RawRequest {
    pub method: (u32, u32),
    pub url: (u32, u32),
    pub headers: (u32, u32),
    pub body: (u32, u32, u32),
    pub secret: (u32, u32),
}

impl RawRequest {
    fn lift(&self, heap: &dyn Heap) -> Result<HttpRequest> {
        let (has_body, offset, length) = self.body;
        let (has_secret, secret) = self.secret;
        Ok(HttpRequest {
            method: lift_string(heap, self.method.0, self.method.1)?,
            url: lift_string(heap, self.url.0, self.url.1)?,
            headers: lift_list(heap, self.headers.0, self.headers.1)?,
            body: if has_body == 0 {
                Vec::new()
            } else {
                heap.read(offset, length)?
            },
            secret: (has_secret != 0).then_some(secret),
        })
    }
}

/// `start-error`
#[derive(Clone, Copy)]
enum StartError {
    Failed,
}

impl Layout for StartError {
    const SIZE: u32 = 1;
    const ALIGN: u32 = 1;
}

impl Lower for StartError {
    fn lower(&self, heap: &dyn Heap, address: u32) -> Result<()> {
        (*self as u8).lower(heap, address)
    }
}

/// `response-state`: pending, ready with the status and the length of the headers, or failed.
enum ResponseState {
    Pending,
    Ready(u16, u32),
    Failed,
}

impl ResponseState {
    fn lower(&self, heap: &dyn Heap, address: u32) -> Result<()> {
        let case = match self {
            Self::Pending => 0u8,
            Self::Ready(status, headers_length) => {
                let response = address + align_to(1, 4);
                status.lower(heap, response)?;
                headers_length.lower(heap, response + align_to(u16::SIZE, 4))?;
                1
            }
            Self::Failed => 2,
        };
        case.lower(heap, address)
    }
}

/// `body-state`
enum BodyState {
    Pending,
    Read(u32),
    End,
    Failed,
}

impl BodyState {
    fn lower(&self, heap: &dyn Heap, address: u32) -> Result<()> {
        let case = match self {
            Self::Pending => 0u8,
            Self::Read(length) => {
                length.lower(heap, address + align_to(1, 4))?;
                1
            }
            Self::End => 2,
            Self::Failed => 3,
        };
        case.lower(heap, address)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HttpResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

struct Entry {
    response: Option<HttpResponse>,
    body_offset: usize,
}

/// The requests of a runtime.
#[derive(Default)]
pub struct HttpTable {
    requests: HashMap<u32, Entry>,
    started: VecDeque<(u32, HttpRequest)>,
    last_id: u32,
    pending: usize,
    max_pending: usize,
    dropped: usize,
}

impl HttpTable {
    /// The requests started since the last call, for the host to send.
    pub fn take_started(&mut self) -> Vec<(u32, HttpRequest)> {
        self.started.drain(..).collect()
    }

    /// Records the response of a request; ignored if the guest dropped it meanwhile.
    pub fn complete(&mut self, id: u32, response: HttpResponse) {
        if let Some(entry) = self.requests.get_mut(&id)
            && entry.response.is_none()
        {
            entry.response = Some(response);
            self.pending -= 1;
        }
    }

    /// Whether a request is still live (not dropped by the guest).
    pub fn is_live(&self, id: u32) -> bool {
        self.requests.contains_key(&id)
    }

    /// The most requests that waited for their responses at the same time.
    pub fn max_pending(&self) -> usize {
        self.max_pending
    }

    /// Requests the guest has not dropped yet.
    pub fn live(&self) -> usize {
        self.requests.len()
    }

    /// Requests the guest dropped.
    pub fn dropped(&self) -> usize {
        self.dropped
    }

    /// Whether a live request has no response yet.
    pub fn is_pending(&self, id: u32) -> bool {
        self.requests.get(&id).is_some_and(|entry| entry.response.is_none())
    }

    /// `start(request) -> result<u32, start-error>`; the result goes to `result`, as for every function here.
    pub fn start(&mut self, heap: &dyn Heap, request: RawRequest, result: u32) -> Result<()> {
        let started = match request.lift(heap) {
            Ok(request) => Ok(self.insert(request)),
            Err(_) => Err(StartError::Failed),
        };
        started.lower(heap, result)
    }

    fn insert(&mut self, request: HttpRequest) -> u32 {
        self.last_id += 1;
        let id = self.last_id;
        self.requests.insert(
            id,
            Entry {
                response: None,
                body_offset: 0,
            },
        );
        self.started.push_back((id, request));
        self.pending += 1;
        self.max_pending = self.max_pending.max(self.pending);
        id
    }

    /// `get-response(id, headers) -> response-state`
    pub fn get_response(&self, heap: &dyn Heap, id: u32, headers: (u32, u32), result: u32) -> Result<()> {
        let state = match self.requests.get(&id).map(|entry| &entry.response) {
            None => ResponseState::Failed,
            Some(None) => ResponseState::Pending,
            Some(Some(response)) => {
                let mut packed = Vec::new();
                for (name, value) in &response.headers {
                    packed.extend((name.len() as u32).to_le_bytes());
                    packed.extend((value.len() as u32).to_le_bytes());
                    packed.extend(name.as_bytes());
                    packed.extend(value.as_bytes());
                }
                if packed.len() > headers.1 as usize {
                    ResponseState::Failed
                } else {
                    heap.write(headers.0, &packed)?;
                    ResponseState::Ready(response.status, packed.len() as u32)
                }
            }
        };
        state.lower(heap, result)
    }

    /// `read-body(id, into) -> body-state`
    pub fn read_body(&mut self, heap: &dyn Heap, id: u32, into: (u32, u32), result: u32) -> Result<()> {
        let state = match self.requests.get_mut(&id) {
            None => BodyState::Failed,
            Some(Entry { response: None, .. }) => BodyState::Pending,
            Some(Entry {
                response: Some(response),
                body_offset,
            }) => {
                let remaining = response.body.get(*body_offset..).unwrap_or_default();
                let chunk = &remaining[..remaining.len().min(into.1 as usize)];
                if remaining.is_empty() {
                    BodyState::End
                } else {
                    heap.write(into.0, chunk)?;
                    *body_offset += chunk.len();
                    BodyState::Read(chunk.len() as u32)
                }
            }
        };
        state.lower(heap, result)
    }

    /// `close(id)`: releases the request; a pending response is ignored when it arrives.
    pub fn close(&mut self, id: u32) {
        if let Some(entry) = self.requests.remove(&id) {
            if entry.response.is_none() {
                self.pending -= 1;
            }
            self.started.retain(|(started, _)| *started != id);
            self.dropped += 1;
        }
    }
}
