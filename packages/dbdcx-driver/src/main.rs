//! File-backed cases for the native SDK driver.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_cast::display::array_value_to_string;
use arrow_ipc::reader::StreamReader;
use dbdcx_driver::{
    Argument, Call, Error, ExecutionEvent, Extension, ExternalSourceFile, Host, HttpRequest, HttpResponse, Kind, Result,
};
use serde::Deserialize;

const HELP: &str = "wasm_udf_runner run <component.wasm> --case <case.json> [--output-dir DIR] [--debug] [--trace]
wasm_udf_runner lldb <component.wasm> --case <case.json> [--trace]
wasm_udf_runner test <component.wasm> --cases <directory> [--debug] [--trace]";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    function: String,
    #[serde(default)]
    kind: FunctionKind,
    #[serde(default)]
    parallelism: Option<usize>,
    #[serde(default)]
    arguments: Vec<Value>,
    #[serde(default)]
    settings: BTreeMap<String, String>,
    #[serde(default)]
    http: Vec<Reply>,
    #[serde(default)]
    external_sources: BTreeMap<String, Vec<Source>>,
    expected: Option<Expected>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "lowercase")]
enum FunctionKind {
    Scalar,
    #[default]
    Table,
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Value {
    Text(String),
    Integer(i64),
    Float(f64),
    Boolean(bool),
    Input { input: PathBuf },
    Sources { sources: String },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    method: String,
    url: String,
    status: u16,
    #[serde(default)]
    headers: Vec<(String, String)>,
    body: Option<String>,
    body_file: Option<PathBuf>,
    #[serde(default)]
    delay_ms: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Source {
    path: String,
    file: Option<PathBuf>,
    #[serde(default)]
    sequential: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Expected {
    rows: Option<usize>,
    batches: Option<usize>,
    output: Option<PathBuf>,
}

fn read(path: &Path) -> Result<Vec<u8>> {
    fs::read(path).map_err(|e| Error::new(format!("{}: {e}", path.display())))
}

struct Fixtures<'a> {
    root: &'a Path,
    replies: Vec<Reply>,
    sets: BTreeMap<String, Vec<Source>>,
    trace: bool,
}

impl Host for Fixtures<'_> {
    fn start_http(&self, request: HttpRequest) -> Result<Pin<Box<dyn Future<Output = HttpResponse>>>> {
        if self.trace {
            eprintln!("HTTP {} {}", request.method, request.url);
        }
        let reply = self
            .replies
            .iter()
            .find(|r| r.method == request.method && r.url == request.url)
            .ok_or_else(|| Error::new(format!("no HTTP fixture for {} {}", request.method, request.url)))?;
        let body = match (&reply.body, &reply.body_file) {
            (Some(_), Some(_)) => return Err(Error::new("specify only one of body and body_file")),
            (_, Some(file)) => read(&self.root.join(file))?,
            (text, None) => text.as_deref().unwrap_or_default().as_bytes().to_vec(),
        };
        let response = HttpResponse {
            status: reply.status,
            headers: reply.headers.clone(),
            body,
        };
        let delay = reply.delay_ms;
        Ok(Box::pin(async move {
            if delay != 0 {
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }
            response
        }))
    }

    fn sources(&self, name: &str) -> Result<Vec<ExternalSourceFile>> {
        self.sets
            .get(name)
            .ok_or_else(|| Error::new(format!("unknown source set {name}")))?
            .iter()
            .map(|source| {
                let content = source
                    .file
                    .as_ref()
                    .map(|file| read(&self.root.join(file)))
                    .transpose()?;
                Ok(ExternalSourceFile {
                    path: source.path.clone(),
                    content,
                    random_access: !source.sequential,
                })
            })
            .collect()
    }

    fn event(&self, event: ExecutionEvent<'_>) -> Result<()> {
        if self.trace {
            match event {
                ExecutionEvent::Output(instance, bytes) => {
                    eprintln!("instance {instance} output {} bytes", bytes.len())
                }
                other => eprintln!("{other:?}"),
            }
        }
        Ok(())
    }
}

fn batches(bytes: &[u8]) -> Result<Vec<RecordBatch>> {
    StreamReader::try_new(bytes, None)
        .map_err(Error::other)?
        .collect::<std::result::Result<_, _>>()
        .map_err(Error::other)
}

fn run(extension: &Extension, file: &Path, trace: bool, test: bool, out: Option<&Path>) -> Result<()> {
    if let Some(dir) = out
        && dir.exists()
        && fs::read_dir(dir).map_err(Error::other)?.next().is_some()
    {
        return Err(Error::new(format!("output directory {} must be empty", dir.display())));
    }
    let root = file.parent().unwrap_or(Path::new("."));
    let case: Case = serde_json::from_slice(&read(file)?).map_err(Error::other)?;
    let mut call = Call::new(
        match case.kind {
            FunctionKind::Table => Kind::Table,
            FunctionKind::Scalar => Kind::Scalar,
        },
        case.function,
    );
    call.settings = case.settings;
    call.parallelism = case.parallelism.unwrap_or(1);
    for value in case.arguments {
        call.arguments.push(match value {
            Value::Text(s) => Argument::Text(s),
            Value::Integer(n) => Argument::Integer(n),
            Value::Float(n) => Argument::Float(n),
            Value::Boolean(b) => Argument::Boolean(b),
            Value::Input { input } => Argument::Input(read(&root.join(input))?),
            Value::Sources { sources } => Argument::Sources(sources),
        });
    }
    let fixtures = Fixtures {
        root,
        replies: case.http,
        sets: case.external_sources,
        trace,
    };
    let result = extension.run(&call, &fixtures)?;
    if trace {
        for log in result.logs {
            eprintln!("{:?} {} {}", log.level, log.topic, log.json);
        }
        eprintln!(
            "{} tasks, {} workers, {} HTTP waits, {} source waits",
            result.run.tasks, result.run.workers, result.run.http_waits, result.run.external_source_waits
        );
    }
    if let Some(dir) = out {
        fs::create_dir_all(dir).map_err(Error::other)?;
    }
    let mut output = Vec::new();
    for (index, stream) in result.run.outputs.iter().enumerate() {
        if let Some(dir) = out {
            fs::write(dir.join(format!("{index:06}.arrow")), stream).map_err(Error::other)?;
        }
        output.extend(batches(stream)?);
    }
    let rows: usize = output.iter().map(RecordBatch::num_rows).sum();
    if !test && out.is_none() {
        println!("{}", result.run.description.columns.join("\t"));
        for batch in &output {
            for row in 0..batch.num_rows() {
                let values = batch
                    .columns()
                    .iter()
                    .map(|column| array_value_to_string(column, row).map_err(Error::other))
                    .collect::<Result<Vec<_>>>()?;
                println!("{}", values.join("\t"));
            }
        }
    }
    if let Some(expected) = case.expected {
        if let Some(n) = expected.rows
            && n != rows
        {
            return Err(Error::new(format!("expected {n} rows, got {rows}")));
        }
        if let Some(n) = expected.batches
            && n != output.len()
        {
            return Err(Error::new(format!("expected {n} batches, got {}", output.len())));
        }
        if let Some(path) = expected.output {
            let wanted = batches(&read(&root.join(&path))?)?;
            if output != wanted {
                let index = output.iter().zip(&wanted).take_while(|(a, b)| a == b).count();
                return Err(Error::new(format!("batch {index} differs from {}", path.display())));
            }
        }
    }
    if !test {
        eprintln!("{rows} rows, {} batches", output.len());
    }
    Ok(())
}

fn main() -> std::process::ExitCode {
    match execute() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e}");
            std::process::ExitCode::FAILURE
        }
    }
}

fn execute() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let test = match args.next().as_deref() {
        Some("test") => true,
        Some("run") => false,
        Some("lldb") => {
            let wasm = args.next().ok_or_else(|| Error::new(HELP))?;
            let status = std::process::Command::new("lldb")
                .args(["-o", "settings set plugin.jit-loader.gdb.enable on", "--"])
                .arg(std::env::current_exe().map_err(Error::other)?)
                .arg("run")
                .arg(wasm)
                .arg("--debug")
                .args(args)
                .status()
                .map_err(|e| Error::new(format!("starting LLDB: {e}")))?;
            return if status.success() {
                Ok(())
            } else {
                Err(Error::new(format!("LLDB exited with {status}")))
            };
        }
        Some("--help" | "-h") => {
            println!("{HELP}");
            return Ok(());
        }
        _ => return Err(Error::new(HELP)),
    };
    let wasm = args.next().ok_or_else(|| Error::new(HELP))?;
    let (mut debug, mut trace, mut out, mut path) = (false, false, None, None);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--debug" => debug = true,
            "--trace" => trace = true,
            "--output-dir" if !test => out = Some(PathBuf::from(args.next().ok_or_else(|| Error::new(HELP))?)),
            "--case" if !test => path = args.next(),
            "--cases" if test => path = args.next(),
            _ => return Err(Error::new(HELP)),
        }
    }
    let path = PathBuf::from(path.ok_or_else(|| Error::new(HELP))?);
    let bytes = read(Path::new(&wasm))?;
    let extension = if debug {
        Extension::debug(&bytes)
    } else {
        Extension::load(&bytes)
    }?;
    if !test {
        return run(&extension, &path, trace, false, out.as_deref());
    }
    let mut cases = Vec::new();
    for entry in fs::read_dir(&path).map_err(Error::other)? {
        let file = entry.map_err(Error::other)?.path();
        if file.is_dir() && file.join("case.json").is_file() {
            cases.push(file.join("case.json"));
        } else if file.extension().is_some_and(|ext| ext == "json") {
            cases.push(file);
        }
    }
    cases.sort();
    if cases.is_empty() {
        return Err(Error::new("no cases found"));
    }
    let mut failures = 0;
    for file in cases {
        match run(&extension, &file, trace, true, None) {
            Ok(()) => println!("PASS {}", file.display()),
            Err(e) => {
                failures += 1;
                eprintln!("FAIL {}: {e}", file.display());
            }
        }
    }
    if failures > 0 {
        return Err(Error::new(format!("{failures} failed cases")));
    }
    Ok(())
}
