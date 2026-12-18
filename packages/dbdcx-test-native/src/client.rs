//! HTTP to real servers, for tests against emulators and services. The other tests use scripted transports.

use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;

use dbdcx_test_core::{Error, HttpRequest, HttpResponse, Result, Transport};
use ureq::{Agent, http};

/// Sends requests as they are: it follows no redirects, decodes no bodies. A request that cannot
/// be sent gets the status 599 with the reason as its body, like in the browser test host.
pub struct HttpClient {
    agent: Agent,
    origins: Option<BTreeSet<Origin>>,
}

/// Hyper checks the exact origin on the UDF and the host on the server.
#[derive(Eq, Ord, PartialEq, PartialOrd)]
pub struct Origin {
    pub origin: String,
    pub host: String,
}

impl Origin {
    fn from_url(url: &str) -> Option<Self> {
        // Use the same parser as the HTTP client. A missing port denotes the scheme's default.
        let uri = url.parse::<http::Uri>().ok()?;
        let (scheme, default_port) = match uri.scheme_str()? {
            "http" => ("http", 80),
            "https" => ("https", 443),
            _ => return None,
        };
        let authority = uri.authority()?;
        if authority.as_str().contains(['@', '*', '%']) {
            return None;
        }
        let host = authority.host();
        let port = if host == authority.as_str() {
            default_port
        } else {
            authority.port_u16().filter(|&port| port != 0)?
        };
        let host = host.strip_suffix('.').unwrap_or(host).to_ascii_lowercase();
        if host.split('.').any(str::is_empty) {
            return None;
        }
        Some(Self {
            origin: format!("{scheme}://{host}:{port}"),
            host,
        })
    }
}

impl HttpClient {
    /// Restrict real requests to these exact HTTP(S) origins, including the effective port.
    pub fn for_origins(origins: impl IntoIterator<Item = impl AsRef<str>>) -> Result<Self> {
        let mut allowed = BTreeSet::new();
        for origin in origins {
            let origin = origin.as_ref();
            let parsed = origin
                .split_once("://")
                .filter(|(_, authority)| !authority.contains(['/', '?', '#']))
                .and_then(|_| Origin::from_url(origin))
                .ok_or_else(|| Error::new("expected an HTTP origin such as https://example.com:443"))?;
            allowed.insert(parsed);
        }
        // Hyper's native Wasm runtime accepts up to 128 distinct origins.
        if !(1..=128).contains(&allowed.len()) {
            return Err(Error::new("expected 1 to 128 HTTP origins"));
        }
        Ok(Self {
            origins: Some(allowed),
            ..Self::default()
        })
    }

    pub fn allowed_origins(&self) -> Option<&BTreeSet<Origin>> {
        self.origins.as_ref()
    }
}

impl Default for HttpClient {
    fn default() -> Self {
        let config = Agent::config_builder()
            .http_status_as_error(false)
            .max_redirects(0)
            .max_redirects_will_error(false)
            .build();
        Self {
            agent: config.into(),
            origins: None,
        }
    }
}

fn send(agent: &Agent, request: &HttpRequest) -> Result<HttpResponse> {
    let mut builder = http::Request::builder()
        .method(request.method.as_str())
        .uri(&request.url);
    for (name, value) in &request.headers {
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
            // The default is 10 MB, the runtime contract has no limit
            .limit(u64::MAX)
            .read_to_vec()
            .map_err(Error::other)?,
    })
}

impl Transport for HttpClient {
    fn send(&self, request: HttpRequest) -> Pin<Box<dyn Future<Output = HttpResponse>>> {
        self.dispatch(request).unwrap_or_else(|error| {
            Box::pin(std::future::ready(HttpResponse {
                status: 599,
                body: error.0.into_bytes(),
                ..Default::default()
            }))
        })
    }

    fn dispatch(&self, mut request: HttpRequest) -> Result<Pin<Box<dyn Future<Output = HttpResponse>>>> {
        if let Some(allowed) = &self.origins {
            let origin = Origin::from_url(&request.url).ok_or_else(|| Error::new("invalid HTTP request URL"))?;
            if !allowed.contains(&origin) {
                return Err(Error::new(format!("HTTP origin is not allowed: {}", origin.origin)));
            }
            // Use the approved authority for the Host header, as Hyper does.
            request.headers.retain(|(name, _)| !name.eq_ignore_ascii_case("host"));
        }
        let agent = self.agent.clone();
        Ok(Box::pin(async move {
            let response = tokio::task::spawn_blocking(move || send(&agent, &request)).await;
            response
                .map_err(Error::other)
                .flatten()
                .unwrap_or_else(|error| HttpResponse {
                    status: 599,
                    headers: vec![],
                    body: error.0.into_bytes(),
                })
        }))
    }
}
