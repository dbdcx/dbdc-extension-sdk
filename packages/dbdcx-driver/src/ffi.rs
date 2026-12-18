//! C ABI for driver.h. Handles belong to the caller, callbacks borrow their arguments for one call.

use std::ffi::{CString, c_char, c_void};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::{ptr, slice, str};

use dbdcx_driver::{
    Argument, Backend, Call, Error, ExecutionEvent, Extension, ExternalSourceFile, Host, HttpClient, HttpRequest,
    HttpResponse, Kind, Result,
};

#[repr(C)]
#[derive(Clone, Copy)]
struct Bytes {
    data: *const u8,
    size: usize,
}

impl Bytes {
    fn borrow(bytes: &[u8]) -> Self {
        Self {
            data: bytes.as_ptr(),
            size: bytes.len(),
        }
    }

    fn bytes(&self) -> &[u8] {
        // The C caller keeps each non-empty span alive for the duration of the call.
        unsafe { span(self.data, self.size) }
    }

    fn text(&self) -> Result<&str> {
        str::from_utf8(self.bytes()).map_err(Error::other)
    }
}

unsafe fn span<'a, T>(data: *const T, size: usize) -> &'a [T] {
    if size == 0 {
        &[]
    } else {
        unsafe { slice::from_raw_parts(data, size) }
    }
}

#[repr(C)]
struct Pair {
    name: Bytes,
    value: Bytes,
}

#[repr(C)]
struct Arg {
    kind: u32,
    value: Bytes,
}

#[repr(C)]
struct Request {
    method: Bytes,
    url: Bytes,
    body: Bytes,
    headers: *const Pair,
    header_count: usize,
}

#[repr(C)]
struct Invocation {
    function: Bytes,
    scalar: bool,
    parallelism: usize,
    arguments: *const Arg,
    argument_count: usize,
}

#[repr(C)]
struct Callbacks {
    context: *mut c_void,
    http: Option<extern "C" fn(*mut c_void, &Request, &mut HttpResponse) -> bool>,
    sources: Option<extern "C" fn(*mut c_void, Bytes, &mut Vec<ExternalSourceFile>) -> bool>,
    output: Option<extern "C" fn(*mut c_void, Bytes) -> bool>,
    http_allowed_origins: *const Bytes,
    http_allowed_origin_count: usize,
    use_http_client: bool,
}

struct CallHost<'a> {
    callbacks: &'a Callbacks,
    client: Option<HttpClient>,
}

impl Host for CallHost<'_> {
    fn http_client(&self) -> Option<&HttpClient> {
        self.client.as_ref()
    }

    fn http(&self, req: HttpRequest) -> Result<HttpResponse> {
        let headers: Vec<_> = req
            .headers
            .iter()
            .map(|(k, v)| Pair {
                name: Bytes::borrow(k.as_bytes()),
                value: Bytes::borrow(v.as_bytes()),
            })
            .collect();
        let request = Request {
            method: Bytes::borrow(req.method.as_bytes()),
            url: Bytes::borrow(req.url.as_bytes()),
            body: Bytes::borrow(&req.body),
            headers: headers.as_ptr(),
            header_count: headers.len(),
        };
        let mut response = HttpResponse::default();
        if !self
            .callbacks
            .http
            .is_some_and(|f| f(self.callbacks.context, &request, &mut response))
        {
            return Err(Error::new(format!(
                "unhandled HTTP request: {} {}",
                req.method, req.url
            )));
        }
        Ok(response)
    }

    fn sources(&self, name: &str) -> Result<Vec<ExternalSourceFile>> {
        let mut set = vec![];
        if !self
            .callbacks
            .sources
            .is_some_and(|f| f(self.callbacks.context, Bytes::borrow(name.as_bytes()), &mut set))
        {
            return Err(Error::new(format!("unhandled source set: {name}")));
        }
        Ok(set)
    }

    fn event(&self, event: ExecutionEvent<'_>) -> Result<()> {
        if let ExecutionEvent::Output(_, bytes) = event
            && self
                .callbacks
                .output
                .is_some_and(|f| !f(self.callbacks.context, Bytes::borrow(bytes)))
        {
            return Err(Error::new("execution stopped by output callback"));
        }
        Ok(())
    }
}

fn checked(operation: impl FnOnce() -> Result<()>) -> *mut c_char {
    let error = match catch_unwind(AssertUnwindSafe(operation)) {
        Ok(Ok(())) => return ptr::null_mut(),
        Ok(Err(error)) => error.0,
        Err(_) => "panic in dbdcx-driver".to_owned(),
    };
    CString::new(error.replace('\0', "\\0")).unwrap().into_raw()
}

#[unsafe(no_mangle)]
extern "C" fn dbdcx_driver_load(component: Bytes, debug: bool, result: &mut *mut Extension) -> *mut c_char {
    checked(|| {
        let ext = if debug {
            Extension::debug(component.bytes())
        } else {
            Extension::load(component.bytes())
        }?;
        *result = Box::into_raw(Box::new(ext));
        Ok(())
    })
}

#[unsafe(no_mangle)]
extern "C" fn dbdcx_driver_load_backend(
    component: Bytes,
    backend: Bytes,
    path: Bytes,
    result: &mut *mut Extension,
) -> *mut c_char {
    checked(|| {
        let mut backend = backend.text()?.parse()?;
        if path.size != 0 {
            match &mut backend {
                Backend::Hyper(target) | Backend::HyperWasm(target) => *target = Some(path.text()?.into()),
                Backend::Wasmtime => return Err(Error::new("the wasmtime backend takes no path")),
            }
        }
        let extension = Extension::load_with_backend(component.bytes(), backend)?;
        *result = Box::into_raw(Box::new(extension));
        Ok(())
    })
}

#[unsafe(no_mangle)]
extern "C" fn dbdcx_driver_run(extension: &Extension, input: &Invocation, host: &Callbacks) -> *mut c_char {
    checked(|| {
        let mut call = Call::new(
            if input.scalar { Kind::Scalar } else { Kind::Table },
            input.function.text()?,
        );
        call.parallelism = input.parallelism;
        for arg in unsafe { span(input.arguments, input.argument_count) } {
            call.arguments.push(match arg.kind {
                0 => Argument::Text(arg.value.text()?.into()),
                1 => Argument::Integer(arg.value.text()?.parse().map_err(Error::other)?),
                2 => Argument::Float(arg.value.text()?.parse().map_err(Error::other)?),
                3 => Argument::Boolean(arg.value.text()?.parse().map_err(Error::other)?),
                4 => Argument::Input(arg.value.bytes().to_vec()),
                5 => Argument::Sources(arg.value.text()?.into()),
                6 => Argument::Null,
                _ => return Err(Error::new("unknown argument kind")),
            });
        }
        let origins = unsafe { span(host.http_allowed_origins, host.http_allowed_origin_count) };
        let client = match (host.use_http_client, origins.is_empty()) {
            (false, true) => None,
            (true, true) => Some(HttpClient::default()),
            (false, false) => Some(HttpClient::for_origins(
                origins.iter().map(Bytes::text).collect::<Result<Vec<_>>>()?,
            )?),
            (true, false) => return Err(Error::new("choose either use_http_client or http_allowed_origins")),
        };
        if client.is_some() && host.http.is_some() {
            return Err(Error::new("cannot combine an HTTP callback with a real HTTP client"));
        }
        extension.run(
            &call,
            &CallHost {
                callbacks: host,
                client,
            },
        )?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn dbdcx_driver_destroy(extension: *mut Extension) {
    if !extension.is_null() {
        drop(unsafe { Box::from_raw(extension) });
    }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn dbdcx_driver_free_error(error: *mut c_char) {
    if !error.is_null() {
        drop(unsafe { CString::from_raw(error) });
    }
}

#[unsafe(no_mangle)]
extern "C" fn dbdcx_driver_response(response: &mut HttpResponse, status: u16, body: Bytes) {
    response.status = status;
    response.body = body.bytes().to_vec();
}

#[unsafe(no_mangle)]
extern "C" fn dbdcx_driver_header(response: &mut HttpResponse, header: Pair) -> bool {
    let (Ok(name), Ok(value)) = (header.name.text(), header.value.text()) else {
        return false;
    };
    response.headers.push((name.into(), value.into()));
    true
}

#[unsafe(no_mangle)]
extern "C" fn dbdcx_driver_source(
    set: &mut Vec<ExternalSourceFile>,
    path: Bytes,
    body: Bytes,
    random_access: bool,
    missing: bool,
) -> bool {
    let Ok(path) = path.text() else { return false };
    set.push(ExternalSourceFile {
        path: path.into(),
        content: (!missing).then(|| body.bytes().to_vec()),
        random_access,
    });
    true
}
