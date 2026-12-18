//! Register the captured component on a private connection and read the query as Arrow IPC.

#[cfg(feature = "cpp_hapi")]
#[path = "hyper/cpp.rs"]
mod client;
#[cfg(all(feature = "hyper", not(feature = "cpp_hapi")))]
#[path = "hyper/rust.rs"]
mod client;
#[cfg(feature = "hyper_wasm")]
mod node;

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, ListArray};
use arrow_cast::display::array_value_to_string;
use arrow_ipc::{reader::StreamReader, writer::StreamWriter};
use arrow_schema::{DataType, Field, SchemaRef};
use dbdcx_manifest::{Manifest, Type};
use dbdcx_schemas::functions as fb;
use dbdcx_test_core::functions::{Description, external_source_argument, stream};
use dbdcx_test_core::scheduler::{Options, Run};
use tempfile::TempDir;

use crate::{Argument, Backend, Call, Error, ExecutionEvent, ExternalSourceFile, Host, Kind, Output, Result, metadata};

enum Client {
    #[cfg(feature = "hyper")]
    Native(Box<client::Client>),
    #[cfg(feature = "hyper_wasm")]
    Node(node::Client),
}

pub struct Component {
    pub backend: Backend,
    client: Client,
    directory: TempDir,
}

/// Both settings are fixed at process startup. A new host list needs a new server.
#[derive(PartialEq, Eq)]
struct ServerConfig {
    parallelism: usize,
    http_hosts: BTreeSet<String>,
}

fn runfile(label: &str) -> Result<PathBuf> {
    runfiles::Runfiles::create()
        .map_err(Error::other)?
        .rlocation(label)
        .ok_or_else(|| Error::new(format!("cannot locate runfile {label}")))
}

impl Component {
    pub fn load(bytes: &[u8], backend: Backend) -> Result<Self> {
        let directory = tempfile::tempdir().map_err(Error::other)?;
        fs::write(directory.path().join("extension.wasm"), bytes).map_err(Error::other)?;
        let (backend, client) = match backend {
            #[cfg(feature = "hyper")]
            Backend::Hyper(path) => {
                let path = path.or_else(|| std::env::var_os("HYPERD_PATH").map(PathBuf::from));
                let bundled = path.is_none();
                let path = match path {
                    Some(path) => path,
                    None => runfile(env!("DBDCX_BUNDLED_HYPERD"))?,
                };
                let hyperd = path
                    .canonicalize()
                    .map_err(|error| Error::new(format!("hyperd {}: {error}", path.display())))?;
                if !hyperd.is_file() {
                    return Err(Error::new(format!(
                        "expected a hyperd executable at {}",
                        hyperd.display()
                    )));
                }
                let client = client::Client::start(&hyperd, directory.path(), bundled)?;
                (Backend::Hyper(Some(hyperd)), Client::Native(Box::new(client)))
            }
            #[cfg(feature = "hyper_wasm")]
            Backend::HyperWasm(path) => {
                let (package, client) = node::Client::load(path, directory.path())?;
                (Backend::HyperWasm(Some(package)), Client::Node(client))
            }
            _ => unreachable!("backend checked when loading the extension"),
        };
        Ok(Self {
            backend,
            client,
            directory,
        })
    }

    pub async fn run(self: &Arc<Self>, manifest: &Manifest, call: &Call, host: &dyn Host) -> Result<Output> {
        if call
            .arguments
            .iter()
            .any(|arg| matches!(arg, Argument::ChangingFiles { .. }))
        {
            return Err(Error::new(
                "changing files between planning and execution requires Wasmtime",
            ));
        }
        let directory = tempfile::tempdir_in(self.directory.path()).map_err(Error::other)?;
        let root = match &self.client {
            #[cfg(feature = "hyper")]
            Client::Native(_) => self.directory.path(),
            // The Node runtime mounts storagePath at /mnt/fs. External scans can use host paths.
            #[cfg(feature = "hyper_wasm")]
            Client::Node(_) => Path::new("/mnt/fs"),
        };
        let module = root.join("extension.wasm");
        let (create, query, config) = statements(manifest, call, host, &module, directory.path())?;
        let component = self.clone();
        // Keep staged inputs alive through completion even if the future is cancelled.
        let bytes = tokio::task::spawn_blocking(move || {
            let _inputs = directory;
            match &component.client {
                #[cfg(feature = "hyper")]
                Client::Native(client) => client.execute(&_inputs, config, &create, &query),
                #[cfg(feature = "hyper_wasm")]
                Client::Node(client) => client.execute(config, &create, &query),
            }
        })
        .await
        .map_err(Error::other)??;
        output(&bytes, host)
    }
}

fn output(bytes: &[u8], host: &dyn Host) -> Result<Output> {
    let reader = StreamReader::try_new(bytes, None).map_err(Error::other)?;
    let schema = reader.schema();
    let mut run = Run {
        description: Description::from_schema(schema.clone()),
        ..Run::default()
    };
    for batch in reader {
        let bytes = stream(&schema, Some(&batch.map_err(Error::other)?))?;
        host.event(ExecutionEvent::Output(0, &bytes))?;
        run.outputs.push(bytes);
    }
    Ok(Output {
        run,
        logs: Vec::new(),
        source_bytes_read: 0,
        live_external_sources: 0,
        live_http_requests: 0,
    })
}

fn literal(value: &str) -> Result<String> {
    if value.contains('\0') {
        return Err(Error::new("Hyper SQL literals cannot contain NUL"));
    }
    Ok(format!("'{}'", value.replace('\'', "''")))
}

fn identifier(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}

fn path_literal(path: &Path) -> Result<String> {
    literal(path.to_str().ok_or_else(|| Error::new("Hyper requires UTF-8 paths"))?)
}

fn sql_type(t: &Type) -> String {
    // The manifest decoder validates type names and their attributes.
    match (t.name.as_str(), t.length, t.precision, t.scale, &t.element) {
        ("array", _, _, _, Some(element)) => format!("{}[]", sql_type(element)),
        ("numeric" | "bignumeric", _, Some(p), Some(s), _) => format!("{}({p},{s})", t.name),
        ("char" | "varchar", Some(n), _, _, _) => format!("{}({n})", t.name),
        ("float", ..) => "real".into(),
        ("double", ..) => "double precision".into(),
        ("char1", ..) => "\"char\"".into(),
        (name, ..) => name.to_owned(),
    }
}

fn constant(column: &ArrayRef, index: usize) -> Result<String> {
    if column.is_null(index) {
        return Ok("NULL".into());
    }
    if let Some(array) = column.as_any().downcast_ref::<ListArray>() {
        let values = array.value(index);
        let items = (0..values.len())
            .map(|i| constant(&values, i))
            .collect::<Result<Vec<_>>>()?;
        return Ok(format!("ARRAY[{}]", items.join(", ")));
    }
    let value = array_value_to_string(column, index).map_err(Error::other)?;
    if column.data_type().is_integer() || column.data_type() == &DataType::Boolean {
        return Ok(value);
    }
    if matches!(column.data_type(), DataType::Binary | DataType::LargeBinary) {
        // Arrow displays binary values as hex. Hyper expects the bytea hex prefix.
        return literal(&format!(r"\x{value}"));
    }
    literal(&value)
}

fn field_type(field: &Field) -> Result<String> {
    Ok(match field.data_type() {
        DataType::Boolean => "boolean".into(),
        DataType::Int16 => "smallint".into(),
        DataType::Int32 => "integer".into(),
        DataType::Int64 => "bigint".into(),
        DataType::UInt32 => "oid".into(),
        DataType::Float32 => "real".into(),
        DataType::Float64 => "double precision".into(),
        DataType::Utf8 | DataType::LargeUtf8 => "varchar".into(),
        DataType::Binary | DataType::LargeBinary => "bytea".into(),
        DataType::Date32 | DataType::Date64 => "date".into(),
        DataType::Time32(_) | DataType::Time64(_) => "time".into(),
        DataType::Timestamp(_, None) => "timestamp".into(),
        DataType::Timestamp(_, Some(_)) => "timestamptz".into(),
        DataType::Interval(_) => "interval".into(),
        DataType::List(element) => format!("{}[]", field_type(element)?),
        DataType::Decimal128(p, s) => format!("numeric({p},{s})"),
        other => return Err(Error::new(format!("unsupported Hyper input type {other}"))),
    })
}

/// Hyper reads the same IPC stream as the SDK. A descriptor also gives an empty stream its column types.
fn input(path: &Path, schema: SchemaRef, batches: &[Vec<u8>]) -> Result<(String, String)> {
    let fields = schema
        .fields()
        .iter()
        .map(|field| Ok(format!("{} {}", identifier(field.name()), field_type(field)?)))
        .collect::<Result<Vec<_>>>()?
        .join(", ");
    let file = fs::File::create(path).map_err(Error::other)?;
    let mut writer = StreamWriter::try_new(file, &schema).map_err(Error::other)?;
    for bytes in batches {
        for batch in crate::decode_batches(bytes)? {
            writer.write(&batch).map_err(Error::other)?;
        }
    }
    writer.finish().map_err(Error::other)?;
    let scan = format!(
        "external({}, format => 'arrowstream', columns => descriptor({fields}))",
        path_literal(path)?
    );
    Ok((fields, scan))
}

fn locations(dir: &Path, position: usize, files: &[ExternalSourceFile]) -> Result<String> {
    let mut paths = Vec::new();
    for (index, file) in files.iter().enumerate() {
        if !file.random_access {
            return Err(Error::new("sequential-only source fixtures require Wasmtime"));
        }
        // Never allow an absolute path or a parent component in a fixture to escape the call directory.
        let name = Path::new(&file.path)
            .file_name()
            .ok_or_else(|| Error::new("missing source file name"))?;
        let folder = dir.join(format!("source-{position}-{index}"));
        fs::create_dir(&folder).map_err(Error::other)?;
        let path = folder.join(name);
        if let Some(content) = &file.content {
            fs::write(&path, content).map_err(Error::other)?;
        }
        paths.push(path_literal(&path)?);
    }
    match paths.as_slice() {
        [] => Err(Error::new("Hyper requires at least one source location")),
        [one] => Ok(one.clone()),
        _ => Ok(format!("ARRAY[{}]", paths.join(", "))),
    }
}

fn statements(
    manifest: &Manifest,
    call: &Call,
    host: &dyn Host,
    module: &Path,
    dir: &Path,
) -> Result<(String, String, ServerConfig)> {
    let mut options = Options {
        kind: call.kind,
        parallelism: call.parallelism,
        ..Default::default()
    };
    let mut sources = std::collections::BTreeMap::new();
    let metadata = metadata::prepare_with(call, manifest, host, &mut options, |position, files| {
        sources.insert(position, locations(dir, position, &files)?);
        Ok(external_source_argument(position as u32, Some(&files)))
    })?
    .metadata;
    let kind = match call.kind {
        Kind::Scalar => dbdcx_manifest::Kind::Scalar,
        Kind::Table => dbdcx_manifest::Kind::Table,
    };
    let function = manifest
        .function(kind, &call.function)
        .ok_or_else(|| Error::new("missing function"))?;
    let scalar = crate::decode_batches(metadata.scalar_arguments.as_deref().unwrap_or_default())?
        .pop()
        .ok_or_else(|| Error::new("missing scalar arguments"))?;
    let mut parameters = vec![];
    let mut arguments = vec![];
    let mut varying = vec![];
    for (position, (param, arg)) in function
        .parameters
        .iter()
        .zip(metadata.arguments.unwrap_or_default())
        .enumerate()
    {
        let name = identifier(&param.name);
        let (ty, value) = match arg.data {
            fb::ArgumentDataT::ScalarArgument(arg) => {
                let ty = sql_type(
                    param
                        .data_type
                        .as_ref()
                        .ok_or_else(|| Error::new("missing parameter type"))?,
                );
                let column = arg.field as usize;
                let value = if arg.constant {
                    let array = scalar.column(column);
                    let value = constant(array, 0)?;
                    // Hyper resolves literals against the parameter type during planning. An explicit
                    // cast can hide a constant (e.g. TPC-H's scale factor) from describe_call.
                    match array.data_type() {
                        // An empty array has no element type of its own.
                        DataType::List(_) => format!("CAST({value} AS {ty})"),
                        _ => value,
                    }
                } else {
                    varying.push(scalar.schema().field(column).clone());
                    name.clone()
                };
                (ty, value)
            }
            fb::ArgumentDataT::TableInput(table) => {
                let index = table.input as usize;
                let schema = StreamReader::try_new(table.schema.as_deref().unwrap_or_default(), None)
                    .map_err(Error::other)?
                    .schema();
                let (fields, scan) = input(
                    &dir.join(format!("input-{index}.arrow")),
                    schema,
                    &options.inputs[index],
                )?;
                (format!("TABLE({fields})"), format!("TABLE(SELECT * FROM {scan})"))
            }
            fb::ArgumentDataT::ExternalSourceArgument(_) => (
                "LOCATION".to_owned(),
                sources
                    .remove(&position)
                    .ok_or_else(|| Error::new("missing source location"))?,
            ),
            _ => return Err(Error::new("unsupported Hyper argument")),
        };
        parameters.push(format!("{name} {ty}"));
        arguments.push(value);
    }
    let mut body = serde_json::json!({"module_path": module, "function": function.name});
    let http_hosts = if let Some(client) = host.http_client() {
        let allowed = client.allowed_origins().ok_or_else(|| {
            Error::new("Hyper requires explicit HTTP origins. Use HttpClient::for_origins or Host.http_allowed_origins")
        })?;
        let origins: Vec<_> = allowed.iter().map(|o| &o.origin).collect();
        body["http_allowed_origins"] = serde_json::json!(origins);
        allowed.iter().map(|o| o.host.clone()).collect()
    } else {
        BTreeSet::new()
    };
    let returns = match &function.returns {
        Some(ty) => sql_type(ty),
        None => "TABLE".to_owned(),
    };
    // The staged inputs stay fixed for this statement. Hyper requires STABLE for calls in a FROM clause.
    let create = format!(
        "CREATE TEMPORARY FUNCTION dbdcx_call({}) RETURNS {returns} AS {} LANGUAGE wasm STABLE",
        parameters.join(", "),
        literal(&body.to_string())?
    );
    let invoke = format!("dbdcx_call({})", arguments.join(", "));
    let query = match call.kind {
        Kind::Table => format!("SELECT * FROM {invoke}"),
        Kind::Scalar => {
            let schema = Arc::new(arrow_schema::Schema::new(varying));
            let (_, scan) = input(&dir.join("input.arrow"), schema, &options.inputs[0])?;
            format!("SELECT {invoke} AS result FROM {scan}")
        }
    };
    Ok((
        create,
        query,
        ServerConfig {
            parallelism: call.parallelism,
            http_hosts,
        },
    ))
}
