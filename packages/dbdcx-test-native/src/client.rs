//! HTTP to real servers, for tests against emulators and services. The other tests use scripted transports.

use std::future::Future;
use std::pin::Pin;

use dbdcx_test_core::{Error, HttpRequest, HttpResponse, Result, Transport};
use ureq::{Agent, http};

/// The most bytes of a response body (worker contract, HTTP).
const MAX_BODY: u64 = 16 * 1024 * 1024;

/// Sends requests as they are: it follows no redirects, decodes no bodies and applies no secrets. A request that cannot
/// be sent gets the status 599 with the reason as its body, like in the browser test host.
pub struct HttpClient(Agent);

impl Default for HttpClient {
    fn default() -> Self {
        let config = Agent::config_builder()
            .http_status_as_error(false)
            .max_redirects(0)
            .max_redirects_will_error(false)
            .build();
        Self(config.into())
    }
}

fn send(agent: &Agent, request: &HttpRequest) -> Result<HttpResponse> {
    if request.secret != 0 {
        return Err(Error::new("the HTTP client of the test host applies no secrets"));
    }
    let mut builder = http::Request::builder()
        .method(request.method.as_str())
        .uri(&request.url);
    for (name, value) in request.header_list()? {
        builder = builder.header(name, value);
    }
    let request = builder.body(request.body.as_slice()).map_err(Error::other)?;
    let mut response = agent.run(request).map_err(Error::other)?;
    let headers = response.headers().iter();
    let headers =
        headers.map(|(name, value)| (name.to_string(), String::from_utf8_lossy(value.as_bytes()).into_owned()));
    Ok(HttpResponse {
        status: response.status().as_u16(),
        headers: headers.collect(),
        body: response
            .body_mut()
            .with_config()
            .limit(MAX_BODY)
            .read_to_vec()
            .map_err(Error::other)?,
    })
}

impl Transport for HttpClient {
    fn send(&self, request: HttpRequest) -> Pin<Box<dyn Future<Output = HttpResponse>>> {
        let agent = self.0.clone();
        Box::pin(async move {
            let response = tokio::task::spawn_blocking(move || send(&agent, &request)).await;
            response
                .map_err(Error::other)
                .flatten()
                .unwrap_or_else(|error| HttpResponse {
                    status: 599,
                    headers: vec![],
                    body: error.0.into_bytes(),
                })
        })
    }
}
