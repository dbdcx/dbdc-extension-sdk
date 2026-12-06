//! The host side of `dbdcx:worker/http`, independent of how requests are sent.
//!
//! The imports of the worker record requests here; the host takes the started requests, sends them however it can
//! (tokio, fetch) and completes them here. The guest sees a request as ready once it is completed.

use std::collections::{HashMap, VecDeque};

use crate::{Error, Heap, Result};

/// `start` failed.
pub const START_FAILED: u64 = u64::MAX;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HttpRequest {
    pub method: String,
    pub url: String,
    /// Packed headers as the guest wrote them
    pub headers: Vec<u8>,
    pub body: Vec<u8>,
    pub secret: u32,
}

impl HttpRequest {
    /// The names and values of the packed headers.
    pub fn header_list(&self) -> Result<Vec<(String, String)>> {
        fn take<'a>(rest: &mut &'a [u8], length: usize) -> Result<&'a [u8]> {
            let (taken, remaining) = rest
                .split_at_checked(length)
                .ok_or_else(|| Error::new("the packed headers are too short"))?;
            *rest = remaining;
            Ok(taken)
        }
        fn length(rest: &mut &[u8]) -> Result<usize> {
            let bytes = take(rest, 4)?.try_into().map_err(Error::other)?;
            Ok(u32::from_le_bytes(bytes) as usize)
        }
        let text = |bytes: &[u8]| String::from_utf8(bytes.to_vec()).map_err(Error::other);
        let mut rest = self.headers.as_slice();
        let mut headers = Vec::new();
        while !rest.is_empty() {
            let (name, value) = (length(&mut rest)?, length(&mut rest)?);
            headers.push((text(take(&mut rest, name)?)?, text(take(&mut rest, value)?)?));
        }
        Ok(headers)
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

/// The requests of a worker.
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

    /// `start(secret, method, url, headers, body) -> u64`
    #[allow(clippy::too_many_arguments)]
    pub fn start(
        &mut self,
        heap: &dyn Heap,
        secret: u32,
        method: (u32, u32),
        url: (u32, u32),
        headers: (u32, u32),
        body: (u32, u32),
    ) -> u64 {
        let read = |(pointer, length): (u32, u32)| heap.read(pointer, length).ok();
        let request = (|| {
            Some(HttpRequest {
                method: String::from_utf8(read(method)?).ok()?,
                url: String::from_utf8(read(url)?).ok()?,
                headers: read(headers)?,
                body: read(body)?,
                secret,
            })
        })();
        let Some(request) = request else {
            return START_FAILED;
        };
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
        u64::from(id)
    }

    /// `ready(request)` and `body_ready(request)`: 1 ready, 0 pending, -1 unknown.
    pub fn ready(&self, id: u32) -> i32 {
        match self.requests.get(&id) {
            Some(entry) => i32::from(entry.response.is_some()),
            None => -1,
        }
    }

    /// `subscribe_response(request)` and `subscribe_body(request)`: a pollable is the request id.
    pub fn subscribe(&self, id: u32) -> i32 {
        if self.requests.contains_key(&id) { id as i32 } else { -1 }
    }

    /// `take_response(request, status_out, headers_out, headers_capacity, headers_len_out, body_pollable_out)`: the
    /// arguments of the import, one to one
    #[allow(clippy::too_many_arguments)]
    pub fn take_response(
        &mut self,
        heap: &dyn Heap,
        id: u32,
        status_out: u32,
        headers_out: u32,
        capacity: u32,
        headers_len_out: u32,
        body_out: u32,
    ) -> i32 {
        let Some(response) = self.requests.get(&id).and_then(|entry| entry.response.as_ref()) else {
            return -1;
        };
        let mut packed = Vec::new();
        for (name, value) in &response.headers {
            packed.extend((name.len() as u32).to_le_bytes());
            packed.extend((value.len() as u32).to_le_bytes());
            packed.extend(name.as_bytes());
            packed.extend(value.as_bytes());
        }
        if packed.len() > capacity as usize {
            return -1;
        }
        let written = heap.write_u16(status_out, response.status).is_ok()
            && heap.write(headers_out, &packed).is_ok()
            && heap.write_u32(headers_len_out, packed.len() as u32).is_ok()
            && heap.write_u32(body_out, id).is_ok();
        if written { 0 } else { -1 }
    }

    /// `read_body(request, destination, capacity, bytes_read_out)`: 0 bytes read, 2 end of body, -1 failure.
    pub fn read_body(&mut self, heap: &dyn Heap, id: u32, destination: u32, capacity: u32, read_out: u32) -> i32 {
        let Some(entry) = self.requests.get_mut(&id) else {
            return -1;
        };
        let Some(response) = &entry.response else {
            return -1;
        };
        let remaining = response.body.get(entry.body_offset..).unwrap_or_default();
        if remaining.is_empty() {
            return if heap.write_u32(read_out, 0).is_ok() { 2 } else { -1 };
        }
        let chunk = &remaining[..remaining.len().min(capacity as usize)];
        if heap.write(destination, chunk).is_err() || heap.write_u32(read_out, chunk.len() as u32).is_err() {
            return -1;
        }
        entry.body_offset += chunk.len();
        0
    }

    /// `drop(request)`: releases the request; a pending response is ignored when it arrives.
    pub fn drop_request(&mut self, id: u32) {
        if let Some(entry) = self.requests.remove(&id) {
            if entry.response.is_none() {
                self.pending -= 1;
            }
            self.started.retain(|(started, _)| *started != id);
            self.dropped += 1;
        }
    }
}
