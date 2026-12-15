//! The host side of `dbdcx:runtime/http`, independent of how requests are sent.
//!
//! The imports of the extension record requests here; the host takes the started requests, sends them however it can
//! (tokio, fetch) and completes them here. The guest sees a request as ready once it is completed.

use std::collections::{HashMap, VecDeque};

use crate::types::{BodyState, ResponseState, StartError};

/// The most bytes of a body that `read-body` returns at once.
const MAX_PIECE: usize = 65_536;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HttpRequest {
    pub method: String,
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    /// The secret binding to apply
    pub secret: Option<u32>,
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

    /// `start(request) -> result<u32, start-error>`
    pub fn start(&mut self, request: HttpRequest) -> Result<u32, StartError> {
        Ok(self.insert(request))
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

    /// `get-response(id) -> response-state`
    pub fn get_response(&self, id: u32) -> ResponseState {
        match self.requests.get(&id).map(|entry| &entry.response) {
            None => ResponseState::Failed,
            Some(None) => ResponseState::Pending,
            Some(Some(response)) => ResponseState::Ready {
                status: response.status,
                headers: response.headers.clone(),
            },
        }
    }

    /// `read-body(id) -> body-state`
    pub fn read_body(&mut self, id: u32) -> BodyState {
        match self.requests.get_mut(&id) {
            None => BodyState::Failed,
            Some(Entry { response: None, .. }) => BodyState::Pending,
            Some(Entry {
                response: Some(response),
                body_offset,
            }) => {
                let remaining = response.body.get(*body_offset..).unwrap_or_default();
                let piece = &remaining[..remaining.len().min(MAX_PIECE)];
                *body_offset += piece.len();
                match piece.is_empty() {
                    true => BodyState::End,
                    false => BodyState::Read(piece.to_vec()),
                }
            }
        }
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
