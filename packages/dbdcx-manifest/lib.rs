//! The manifest of an extension (runtime contract, Manifest). Its author writes it as `dbdcx.yaml`. The build validates
//! it, checks that its functions are those that the extension registers, and writes it into the component as the custom
//! section `dbdcx-manifest`, right after the header, so that a host reads it from the first bytes of the file. Hosts,
//! the registry and `contract check` read it back.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::path::{Component, Path};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use arrow_schema::{DataType, Field, IntervalUnit, Schema, TimeUnit};
use dbdcx_schemas::runtime::{
    CapabilityT, ExampleT, FunctionDeclarationT, FunctionKind, ImageT, LogoT, Manifest as ManifestTable, ManifestT,
    ParameterKind, ParameterT,
};
use serde::de::{self, IgnoredAny, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use wasmparser::{Encoding, Parser, Payload};

/// The custom section of the component with the `Manifest` FlatBuffer.
pub const MANIFEST_SECTION: &str = "dbdcx-manifest";

/// The custom section of the code module in which the SDKs list the functions that the extension registers, as lines
/// `<kind> <name>`.
pub const REGISTERED_SECTION: &str = "dbdcx-registered";

/// The capability of the functions, which every extension has.
const FUNCTIONS: &str = "functions";

/// The version of the contract whose manifests declare no parameters and no result types.
const WITHOUT_SIGNATURES: &str = "0.1.0";

/// The name of the field of the result of a scalar function.
const RESULT: &str = "result";

/// The manifest of an extension, of its `dbdcx.yaml` with the files of its logo.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Manifest {
    /// The id of the extension, e.g. `xlsx`
    pub name: String,
    pub title: String,
    pub description: String,
    /// The version of the extension, e.g. `1.2.0`; its release has the tag `v<version>`
    pub version: String,
    pub functions: Vec<Function>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub examples: Vec<Example>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub logo: Option<Logo>,
}

/// The manifest as its author writes it in `dbdcx.yaml`, which names the files of the logo. Its unknown fields and
/// those of the logo may be of a newer SDK and are only warnings (`unknown_fields`); those of a function, a parameter
/// or an example are errors.
#[derive(Deserialize)]
struct Written {
    name: String,
    title: String,
    description: String,
    version: String,
    functions: Vec<Function>,
    #[serde(default)]
    examples: Vec<Example>,
    #[serde(default)]
    logo: Option<WrittenLogo>,
}

/// The files of the logo, relative to `dbdcx.yaml`.
#[derive(Deserialize)]
struct WrittenLogo {
    light_theme: String,
    #[serde(default)]
    dark_theme: Option<String>,
    #[serde(default)]
    monochrome: Option<String>,
}

/// The fields of `dbdcx.yaml` and of its logo that this version does not know and ignores, e.g. `logo.sepia`: fields
/// of a newer SDK, or typos.
pub fn unknown_fields(yaml: &str) -> Result<Vec<String>> {
    const MANIFEST: &[&str] = &[
        "name",
        "title",
        "description",
        "version",
        "functions",
        "examples",
        "logo",
    ];
    const LOGO: &[&str] = &["light_theme", "dark_theme", "monochrome"];
    #[derive(Deserialize)]
    struct Fields {
        #[serde(default)]
        logo: Option<BTreeMap<String, IgnoredAny>>,
    }
    let manifest: BTreeMap<String, IgnoredAny> = serde_saphyr::from_str(yaml)?;
    let fields: Fields = serde_saphyr::from_str(yaml)?;
    let unknown = manifest.into_keys().filter(|field| !MANIFEST.contains(&field.as_str()));
    let logo = fields.logo.unwrap_or_default().into_keys();
    let unknown_logo = logo.filter(|field| !LOGO.contains(&field.as_str()));
    Ok(unknown
        .chain(unknown_logo.map(|field| format!("logo.{field}")))
        .collect())
}

/// The logo of an extension, which hosts show next to its title.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Logo {
    /// For a light theme, on a light background
    pub light_theme: Image,
    /// For a dark theme, on a dark background; hosts use the one for a light theme without it
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dark_theme: Option<Image>,
    /// An SVG that paints with `currentColor`, for hosts that draw the logo in a color of their own: they use only its
    /// alpha channel, e.g. as a CSS mask
    #[serde(skip_serializing_if = "Option::is_none")]
    pub monochrome: Option<Image>,
}

/// An SVG or PNG file, which `manifest print` prints as a data URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Image {
    /// `image/svg+xml` or `image/png`
    pub media_type: String,
    pub data: Vec<u8>,
}

const SVG: &str = "image/svg+xml";
const PNG: &str = "image/png";

/// The largest file of an image.
const MAX_IMAGE_BYTES: usize = 64 * 1024;

/// The sides of a PNG, in pixels.
const PNG_PIXELS: std::ops::RangeInclusive<u32> = 64..=1024;

impl Image {
    /// The image as a data URL, e.g. for `<img src>`.
    pub fn data_url(&self) -> String {
        format!("data:{};base64,{}", self.media_type, base64(&self.data))
    }

    /// Lists what is wrong with the image: its size, and an SVG with scripts or a PNG that is not square.
    fn check(&self, problems: &mut Vec<String>, what: &str) {
        if self.data.len() > MAX_IMAGE_BYTES {
            problems.push(format!("{what} has {} bytes, not at most 64 KiB", self.data.len()));
        }
        match self.media_type.as_str() {
            SVG => match std::str::from_utf8(&self.data) {
                Ok(text) if text.contains("<svg") => {
                    if has_script(text) {
                        problems.push(format!(
                            "{what} is an SVG with a script, a javascript: URL or an event attribute such as onload"
                        ));
                    }
                }
                _ => problems.push(format!("{what} is no SVG")),
            },
            PNG => match png_size(&self.data) {
                Some((width, height)) if width == height && PNG_PIXELS.contains(&width) => {}
                Some((width, height)) => problems.push(format!(
                    "{what} is a PNG of {width}x{height} pixels, not square with 64 to 1024 on each side"
                )),
                None => problems.push(format!("{what} is no PNG")),
            },
            other => problems.push(format!("{what} is of the media type {other:?}, not {SVG} or {PNG}")),
        }
    }

    fn encode(&self) -> ImageT {
        let mut image = ImageT::default();
        image.media_type = Some(self.media_type.clone());
        image.data = Some(self.data.clone());
        image
    }

    fn decode(image: ImageT) -> Image {
        Image {
            media_type: image.media_type.unwrap_or_default(),
            data: image.data.unwrap_or_default(),
        }
    }
}

impl Serialize for Image {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.data_url())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Scalar,
    Table,
}

impl Kind {
    fn parse(text: &str) -> Option<Kind> {
        match text {
            "scalar" => Some(Kind::Scalar),
            "table" => Some(Kind::Table),
            _ => None,
        }
    }

    fn schema(self) -> FunctionKind {
        match self {
            Kind::Scalar => FunctionKind::Scalar,
            Kind::Table => FunctionKind::Table,
        }
    }

    fn of(kind: FunctionKind) -> Result<Kind> {
        match kind {
            FunctionKind::Scalar => Ok(Kind::Scalar),
            FunctionKind::Table => Ok(Kind::Table),
            other => bail!("unknown kind of function {}", other.0),
        }
    }
}

impl fmt::Display for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Kind::Scalar => "scalar",
            Kind::Table => "table",
        })
    }
}

/// A function that the extension registers.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Function {
    pub name: String,
    pub kind: Kind,
    pub description: String,
    /// In SQL order, `[]` if it has none; empty in manifests of contract 0.1.0, which declare none
    pub parameters: Vec<Parameter>,
    /// The type of the result of a scalar function. A table function has none: its planner describes its output.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub returns: Option<Type>,
}

impl Function {
    /// Lists what is wrong with the parameters and the result type of the function. Without signatures, as in
    /// manifests of contract 0.1.0, a scalar function has no result type.
    fn check_signature(&self, problems: &mut Vec<String>, name: &str, signatures: bool) {
        if self.parameters.len() > 100 {
            problems.push(format!(
                "{name} has {} parameters, not at most 100",
                self.parameters.len()
            ));
        }
        let mut names = HashSet::new();
        let mut optional = None;
        for parameter in &self.parameters {
            let what = format!("parameter {} of {name}", parameter.name);
            identifier(problems, &format!("a parameter of {name}"), &parameter.name);
            if !names.insert(&parameter.name) {
                problems.push(format!("{what} is declared twice"));
            }
            if let Some(description) = &parameter.description {
                text(problems, &format!("the description of {what}"), description);
            }
            match (&parameter.kind, &parameter.data_type) {
                (Argument::Scalar, Some(data_type)) => data_type.check(problems, &format!("the type of {what}")),
                (Argument::Scalar, None) => problems.push(format!("{what} is scalar, but has no type")),
                (_, Some(_)) => problems.push(format!("{what} has a type, but only scalar parameters have one")),
                (_, None) => {}
            }
            if parameter.optional && parameter.kind != Argument::Scalar {
                problems.push(format!("{what} is optional, but only scalar parameters can be"));
            }
            if let Some(optional) = optional.filter(|_| !parameter.optional) {
                problems.push(format!(
                    "{what} is not optional, but follows the optional parameter {optional}"
                ));
            }
            if parameter.optional {
                optional = optional.or(Some(&parameter.name));
            }
        }
        match (self.kind, &self.returns) {
            (Kind::Scalar, Some(returns)) => returns.check(problems, &format!("the result type of {name}")),
            (Kind::Scalar, None) if signatures => problems.push(format!("{name} has no result type (returns)")),
            (Kind::Table, Some(_)) => problems.push(format!(
                "{name} has a result type, but only scalar functions have one: a table function describes its output"
            )),
            _ => {}
        }
    }
}

/// A parameter of a function in SQL.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Parameter {
    pub name: String,
    #[serde(default)]
    pub kind: Argument,
    /// The type of a scalar parameter
    #[serde(default, rename = "type", skip_serializing_if = "Option::is_none")]
    pub data_type: Option<Type>,
    /// Whether a call may leave it out, and gets NULL: only scalar parameters, after the others
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub optional: bool,
    /// What it means, for users
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// What a parameter takes: the kind of its argument in the metadata of a call (functions contract, Metadata).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Argument {
    /// A value of the type of the parameter
    #[default]
    Scalar,
    /// A table that the function reads
    TableInput,
    /// A list of columns
    Schema,
    /// A table of the database that the function does not read as an input
    TableReference,
    /// Files or objects that the host reads for the function
    ExternalSource,
}

impl Argument {
    fn schema(self) -> ParameterKind {
        match self {
            Argument::Scalar => ParameterKind::Scalar,
            Argument::TableInput => ParameterKind::TableInput,
            Argument::Schema => ParameterKind::Schema,
            Argument::TableReference => ParameterKind::TableReference,
            Argument::ExternalSource => ParameterKind::ExternalSource,
        }
    }

    fn of(kind: ParameterKind) -> Result<Argument> {
        Ok(match kind {
            ParameterKind::Scalar => Argument::Scalar,
            ParameterKind::TableInput => Argument::TableInput,
            ParameterKind::Schema => Argument::Schema,
            ParameterKind::TableReference => Argument::TableReference,
            ParameterKind::ExternalSource => Argument::ExternalSource,
            other => bail!("unknown kind of parameter {}", other.0),
        })
    }
}

/// A SQL type of the contract, which the manifest has as an Arrow field (functions contract, Types And Values). Authors
/// write `{name: numeric, precision: 18, scale: 2}`, or only the name of a type without attributes, e.g. `bigint`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Type {
    /// E.g. `bigint`, `varchar`, `numeric` or `array`
    pub name: String,
    /// `varchar` (optional), `char`: the most characters
    #[serde(skip_serializing_if = "Option::is_none")]
    pub length: Option<u32>,
    /// `numeric`, `bignumeric`: the most digits, 1 to 38
    #[serde(skip_serializing_if = "Option::is_none")]
    pub precision: Option<u8>,
    /// `numeric`, `bignumeric`: the digits after the point, at most the precision
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scale: Option<u8>,
    /// `array`: the type of its elements
    #[serde(skip_serializing_if = "Option::is_none")]
    pub element: Option<Box<Type>>,
}

/// The attributes of a type, as its author writes them.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TypeFields {
    name: String,
    length: Option<u32>,
    precision: Option<u8>,
    scale: Option<u8>,
    element: Option<Box<Type>>,
}

impl<'de> Deserialize<'de> for Type {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Type, D::Error> {
        struct TypeVisitor;
        impl<'de> Visitor<'de> for TypeVisitor {
            type Value = Type;

            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a type, e.g. bigint or {name: numeric, precision: 18, scale: 2}")
            }

            fn visit_str<E: de::Error>(self, name: &str) -> std::result::Result<Type, E> {
                Ok(Type::named(name))
            }

            fn visit_map<A: MapAccess<'de>>(self, map: A) -> std::result::Result<Type, A::Error> {
                let fields = TypeFields::deserialize(de::value::MapAccessDeserializer::new(map))?;
                Ok(Type {
                    name: fields.name,
                    length: fields.length,
                    precision: fields.precision,
                    scale: fields.scale,
                    element: fields.element,
                })
            }
        }
        deserializer.deserialize_any(TypeVisitor)
    }
}

/// The types without attributes and with an optional length, and their `dbdcx:type` where the Arrow type is ambiguous
/// (functions contract, Arrow IPC). `numeric`, `bignumeric` and `array` have attributes that they need.
const TYPES: [(&str, Option<&str>); 18] = [
    ("bool", None),
    ("smallint", None),
    ("integer", None),
    ("bigint", None),
    ("oid", Some("Oid")),
    ("float", None),
    ("double", None),
    ("varchar", None),
    ("char", Some("Char")),
    ("char1", Some("Char1")),
    ("json", Some("JSON")),
    ("bytea", None),
    ("geography", Some("Geography")),
    ("date", None),
    ("time", None),
    ("timestamp", None),
    ("timestamptz", None),
    ("interval", None),
];

const TYPE_KEY: &str = "dbdcx:type";
const LENGTH_KEY: &str = "dbdcx:max_string_length";

impl Type {
    /// A type without attributes, e.g. `bigint`.
    pub fn named(name: &str) -> Type {
        Type {
            name: name.to_string(),
            length: None,
            precision: None,
            scale: None,
            element: None,
        }
    }

    /// Lists what is wrong with the type.
    fn check(&self, problems: &mut Vec<String>, what: &str) {
        let attributes = |length: bool, decimal: bool, element: bool| {
            (self.length.is_some() <= length)
                && (self.precision.is_some() <= decimal)
                && (self.scale.is_some() <= decimal)
                && (self.element.is_some() <= element)
        };
        let valid = match self.name.as_str() {
            "varchar" => attributes(true, false, false),
            "char" => attributes(true, false, false) && self.length.is_some(),
            "numeric" | "bignumeric" => {
                attributes(false, true, false)
                    && matches!((self.precision, self.scale), (Some(precision), Some(scale))
                        if (1..=38).contains(&precision) && scale <= precision)
            }
            "array" => attributes(false, false, true) && self.element.is_some(),
            name => TYPES.iter().any(|(type_name, _)| *type_name == name) && attributes(false, false, false),
        };
        if !valid || self.length == Some(0) {
            problems.push(format!(
                "{what} is no type: {}, varchar with an optional length, char with a length, numeric or bignumeric \
                 with a precision of 1 to 38 and a scale of at most that, or array with an element",
                TYPES
                    .iter()
                    .map(|(name, _)| *name)
                    .filter(|name| !matches!(*name, "varchar" | "char"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        if let Some(element) = &self.element {
            element.check(problems, &format!("the element of {what}"));
        }
    }

    /// The Arrow field of a valid type, e.g. of a parameter in the scalar arguments of a call.
    pub fn field(&self, name: &str) -> Field {
        let data_type = match self.name.as_str() {
            "bool" => DataType::Boolean,
            "smallint" => DataType::Int16,
            "integer" => DataType::Int32,
            "bigint" => DataType::Int64,
            "oid" => DataType::UInt32,
            "float" => DataType::Float32,
            "double" => DataType::Float64,
            "varchar" | "char" | "char1" | "json" => DataType::Utf8,
            "bytea" | "geography" => DataType::Binary,
            "numeric" | "bignumeric" => {
                DataType::Decimal128(self.precision.unwrap_or_default(), self.scale.unwrap_or_default() as i8)
            }
            "date" => DataType::Date64,
            "time" => DataType::Time64(TimeUnit::Microsecond),
            "timestamp" => DataType::Timestamp(TimeUnit::Microsecond, None),
            "timestamptz" => DataType::Timestamp(TimeUnit::Microsecond, Some("Utc".into())),
            "interval" => DataType::Interval(IntervalUnit::MonthDayNano),
            "array" => match &self.element {
                Some(element) => DataType::List(Arc::new(element.field("element"))),
                None => DataType::Null,
            },
            _ => DataType::Null,
        };
        let mut metadata = HashMap::new();
        let tag = match self.name.as_str() {
            "bignumeric" => Some("BigNumeric"),
            name => tag_of(name),
        };
        if let Some(tag) = tag {
            metadata.insert(TYPE_KEY.to_string(), tag.to_string());
        }
        if let Some(length) = self.length {
            metadata.insert(LENGTH_KEY.to_string(), length.to_string());
        }
        Field::new(name, data_type, true).with_metadata(metadata)
    }

    /// The type of an Arrow field, which must be the field of a type of the contract.
    fn of(field: &Field) -> Result<Type> {
        let tag = field.metadata().get(TYPE_KEY).map(String::as_str);
        let mut found = match field.data_type() {
            DataType::Decimal128(precision, scale) => Type {
                precision: Some(*precision),
                scale: u8::try_from(*scale).ok(),
                ..Type::named(if tag == Some("BigNumeric") {
                    "bignumeric"
                } else {
                    "numeric"
                })
            },
            DataType::List(element) => Type {
                element: Some(Box::new(Type::of(element)?)),
                ..Type::named("array")
            },
            data_type => {
                let name = TYPES
                    .iter()
                    .map(|(name, _)| *name)
                    .find(|name| Type::named(name).field("").data_type() == data_type && tag_of(name) == tag)
                    .unwrap_or("unknown");
                Type::named(name)
            }
        };
        found.length = match field.metadata().get(LENGTH_KEY) {
            Some(length) => Some(length.parse().context("a length is no number")?),
            None => None,
        };
        let mut problems = Vec::new();
        found.check(&mut problems, "it");
        if !problems.is_empty() || found.field(field.name()) != *field {
            bail!("the field {field:?} is no type of the contract");
        }
        Ok(found)
    }

    /// A schema-only Arrow IPC stream with the field of a valid type.
    fn encode(&self, name: &str) -> Result<Vec<u8>> {
        let schema = Schema::new(vec![self.field(name)]);
        let mut writer = arrow_ipc::writer::StreamWriter::try_new(Vec::new(), &schema)?;
        writer.finish()?;
        Ok(writer.into_inner()?)
    }

    /// The type of a schema-only Arrow IPC stream with one field, of this name.
    fn decode(stream: &[u8], name: &str) -> Result<Type> {
        let reader = arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(stream), None)?;
        let schema = reader.schema();
        match schema.fields().as_ref() {
            [field] if field.name() == name => Type::of(field),
            _ => bail!("the type of {name} is not one field {name}"),
        }
    }
}

/// The `dbdcx:type` of a type without attributes.
fn tag_of(name: &str) -> Option<&'static str> {
    TYPES
        .iter()
        .find(|(type_name, _)| *type_name == name)
        .and_then(|(_, tag)| *tag)
}

/// How users use a function: statements that they run, in their order.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Example {
    pub title: String,
    pub description: String,
    pub function: String,
    /// The kind of the function, needed only if a scalar and a table function have its name
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<Kind>,
    pub statements: Vec<String>,
}

impl Manifest {
    /// The manifest of `dbdcx.yaml`, valid. Its values are strings as written, also e.g. `0.10` or `yes`, as serde
    /// asks for strings. Descriptions and statements lose trailing whitespace and the blank lines around them, e.g. the
    /// final newline of a block scalar (`|` or `>`), which already has no indentation of its own.
    ///
    /// `file` reads a file of the logo by its path relative to `dbdcx.yaml`, in its directory or below.
    pub fn parse(yaml: &str, mut file: impl FnMut(&str) -> Result<Vec<u8>>) -> Result<Manifest> {
        let written: Written = serde_saphyr::from_str(yaml)?;
        let mut image = |path: String| -> Result<Image> {
            let media_type = match path.rsplit_once('.') {
                Some((_, "svg")) => SVG,
                Some((_, "png")) => PNG,
                _ => bail!("the logo {path:?} is no .svg or .png file"),
            };
            let relative = Path::new(&path)
                .components()
                .all(|component| matches!(component, Component::Normal(_) | Component::CurDir));
            if !relative {
                bail!("the logo {path:?} is not in the directory of dbdcx.yaml or below it");
            }
            Ok(Image {
                media_type: media_type.to_string(),
                data: file(&path).with_context(|| format!("the logo {path}"))?,
            })
        };
        let logo = match written.logo {
            Some(logo) => Some(Logo {
                light_theme: image(logo.light_theme)?,
                dark_theme: logo.dark_theme.map(&mut image).transpose()?,
                monochrome: logo.monochrome.map(&mut image).transpose()?,
            }),
            None => None,
        };
        let mut manifest = Manifest {
            name: written.name,
            title: written.title,
            description: written.description,
            version: written.version,
            functions: written.functions,
            examples: written.examples,
            logo,
        };
        manifest.description = tidy(&manifest.description);
        for function in &mut manifest.functions {
            function.description = tidy(&function.description);
            for parameter in &mut function.parameters {
                parameter.description = parameter.description.as_deref().map(tidy);
            }
        }
        for example in &mut manifest.examples {
            example.description = tidy(&example.description);
            for statement in &mut example.statements {
                *statement = tidy(statement);
            }
        }
        manifest.validate()?;
        Ok(manifest)
    }

    /// The function of this kind and name; None if the manifest declares none.
    pub fn function(&self, kind: Kind, name: &str) -> Option<&Function> {
        self.functions
            .iter()
            .find(|function| function.kind == kind && function.name == name)
    }

    /// Checks that no scalar function has the name of a table function. The contract allows it, so files that have both
    /// are read, but Hyper finds such calls ambiguous and cannot install the functions by name.
    pub fn check_unique_names(&self) -> Result<()> {
        for function in &self.functions {
            if function.kind == Kind::Scalar && self.function(Kind::Table, &function.name).is_some() {
                bail!(
                    "{} is a scalar and a table function, which hosts cannot tell apart: rename one",
                    function.name
                );
            }
        }
        Ok(())
    }

    /// Checks the rules of the contracts and of the registry, and lists every problem.
    pub fn validate(&self) -> Result<()> {
        self.check(true)
    }

    /// The same for a manifest that declares the parameters and the result types of its functions, or not, as those
    /// of contract 0.1.0.
    fn check(&self, signatures: bool) -> Result<()> {
        let mut problems = Vec::new();
        name(&mut problems, &self.name);
        line(&mut problems, "the title", &self.title);
        text(&mut problems, "the description", &self.description);
        if !is_version(&self.version) {
            problems.push(format!("the version {:?} is no version like 1.2.0", self.version));
        }
        if self.functions.is_empty() {
            problems.push("it declares no functions".to_string());
        }
        let mut functions = HashSet::new();
        for function in &self.functions {
            identifier(&mut problems, "a function", &function.name);
            let name = format!("{} function {}", function.kind, function.name);
            text(
                &mut problems,
                &format!("the description of {name}"),
                &function.description,
            );
            if !functions.insert((function.kind, &function.name)) {
                problems.push(format!("{name} is declared twice"));
            }
            function.check_signature(&mut problems, &name, signatures);
        }
        if let Some(logo) = &self.logo {
            logo.light_theme.check(&mut problems, "the logo for a light theme");
            if let Some(dark_theme) = &logo.dark_theme {
                dark_theme.check(&mut problems, "the logo for a dark theme");
            }
            if let Some(monochrome) = &logo.monochrome {
                monochrome.check(&mut problems, "the monochrome logo");
                if monochrome.media_type != SVG || !contains(&monochrome.data, b"currentColor") {
                    problems.push("the monochrome logo is no SVG that paints with currentColor".to_string());
                }
            }
        }
        if self.examples.len() > 20 {
            problems.push(format!("it has {} examples, not at most 20", self.examples.len()));
        }
        for example in &self.examples {
            let name = format!("example {:?}", example.title);
            line(&mut problems, &format!("the title of {name}"), &example.title);
            text(
                &mut problems,
                &format!("the description of {name}"),
                &example.description,
            );
            if let Err(error) = self.example_kind(example) {
                problems.push(format!("{name}: {error}"));
            }
            if !(1..=20).contains(&example.statements.len()) {
                problems.push(format!(
                    "{name} has {} statements, not 1 to 20",
                    example.statements.len()
                ));
            }
            for statement in &example.statements {
                if statement.trim().is_empty() || statement.chars().count() > 10000 {
                    problems.push(format!(
                        "{name} has a statement that is empty or longer than 10000 characters"
                    ));
                }
            }
        }
        if !problems.is_empty() {
            bail!("the manifest is not valid:\n  {}", problems.join("\n  "));
        }
        Ok(())
    }

    /// The kind of the function of an example.
    fn example_kind(&self, example: &Example) -> Result<Kind> {
        let kinds: Vec<Kind> = self
            .functions
            .iter()
            .filter(|function| function.name == example.function)
            .map(|function| function.kind)
            .collect();
        match (example.kind, kinds.as_slice()) {
            (Some(kind), kinds) if kinds.contains(&kind) => Ok(kind),
            (None, [kind]) => Ok(*kind),
            (None, [_, _]) => bail!("{} is a scalar and a table function: name its kind", example.function),
            (Some(kind), _) => bail!("the manifest declares no {kind} function {}", example.function),
            (None, _) => bail!("the manifest declares no function {}", example.function),
        }
    }

    /// The `Manifest` FlatBuffer of an extension of a version of the contract.
    pub fn encode(&self, contract: &str) -> Result<Vec<u8>> {
        // The owned types of flatc are non-exhaustive
        let mut capability = CapabilityT::default();
        capability.name = Some(FUNCTIONS.to_string());
        capability.version = Some(contract.to_string());
        let mut manifest = ManifestT::default();
        manifest.id = Some(self.name.clone());
        manifest.title = Some(self.title.clone());
        manifest.description = Some(self.description.clone());
        manifest.version = Some(self.version.clone());
        manifest.capabilities = Some(vec![capability]);
        let mut examples = Vec::new();
        for example in &self.examples {
            let mut table = ExampleT::default();
            table.title = Some(example.title.clone());
            table.description = Some(example.description.clone());
            table.function = Some(example.function.clone());
            table.function_kind = self.example_kind(example)?.schema();
            table.statements = Some(example.statements.clone());
            examples.push(table);
        }
        let mut functions = Vec::new();
        for function in &self.functions {
            let mut declaration = FunctionDeclarationT::default();
            declaration.name = Some(function.name.clone());
            declaration.kind = function.kind.schema();
            declaration.description = Some(function.description.clone());
            let mut parameters = Vec::new();
            for parameter in &function.parameters {
                let mut table = ParameterT::default();
                table.name = Some(parameter.name.clone());
                table.kind = parameter.kind.schema();
                table.type_ = match &parameter.data_type {
                    Some(data_type) => Some(data_type.encode(&parameter.name)?),
                    None => None,
                };
                table.optional = parameter.optional;
                table.description = parameter.description.clone();
                parameters.push(table);
            }
            declaration.parameters = Some(parameters);
            declaration.result = match &function.returns {
                Some(returns) => Some(returns.encode(RESULT)?),
                None => None,
            };
            functions.push(declaration);
        }
        manifest.functions = Some(functions);
        manifest.examples = Some(examples);
        manifest.logo = self.logo.as_ref().map(|logo| {
            let mut table = LogoT::default();
            table.light_theme = Box::new(logo.light_theme.encode());
            table.dark_theme = logo.dark_theme.as_ref().map(|image| Box::new(image.encode()));
            table.monochrome = logo.monochrome.as_ref().map(|image| Box::new(image.encode()));
            Box::new(table)
        });
        let mut builder = flatbuffers::FlatBufferBuilder::new();
        let root = manifest.pack(&mut builder);
        builder.finish(root, None);
        Ok(builder.finished_data().to_vec())
    }

    /// The manifest of a `Manifest` FlatBuffer, and the version of its capability `functions`. The kind of an example
    /// is only there if a scalar and a table function have its name, as authors write it.
    pub fn decode(manifest: &[u8]) -> Result<(Manifest, String)> {
        let manifest = flatbuffers::root::<ManifestTable>(manifest)
            .context("dbdcx-manifest is no Manifest")?
            .unpack();
        let capabilities = manifest.capabilities.unwrap_or_default();
        let contract = match capabilities.as_slice() {
            [capability] if capability.name.as_deref() == Some(FUNCTIONS) => capability
                .version
                .clone()
                .context("the capability functions has no version")?,
            _ => bail!("the manifest has other capabilities than {FUNCTIONS}"),
        };
        let mut declared = Vec::new();
        for function in manifest.functions.unwrap_or_default() {
            let name = function.name.unwrap_or_default();
            let mut parameters = Vec::new();
            for parameter in function.parameters.unwrap_or_default() {
                let parameter_name = parameter.name.unwrap_or_default();
                parameters.push(Parameter {
                    kind: Argument::of(parameter.kind)?,
                    data_type: match parameter.type_ {
                        Some(stream) => Some(
                            Type::decode(&stream, &parameter_name)
                                .with_context(|| format!("parameter {parameter_name} of {name}"))?,
                        ),
                        None => None,
                    },
                    optional: parameter.optional,
                    description: parameter.description,
                    name: parameter_name,
                });
            }
            declared.push(Function {
                kind: Kind::of(function.kind)?,
                description: function.description.unwrap_or_default(),
                parameters,
                returns: match function.result {
                    Some(stream) => {
                        Some(Type::decode(&stream, RESULT).with_context(|| format!("the result of {name}"))?)
                    }
                    None => None,
                },
                name,
            });
        }
        let mut examples = Vec::new();
        for example in manifest.examples.unwrap_or_default() {
            let function = example.function.unwrap_or_default();
            let kinds = declared.iter().filter(|declared| declared.name == function).count();
            examples.push(Example {
                title: example.title.unwrap_or_default(),
                description: example.description.unwrap_or_default(),
                kind: if kinds > 1 {
                    Some(Kind::of(example.function_kind)?)
                } else {
                    None
                },
                function,
                statements: example.statements.unwrap_or_default(),
            });
        }
        let manifest = Manifest {
            name: manifest.id.unwrap_or_default(),
            title: manifest.title.unwrap_or_default(),
            description: manifest.description.unwrap_or_default(),
            version: manifest.version.unwrap_or_default(),
            functions: declared,
            examples,
            logo: manifest.logo.map(|logo| Logo {
                light_theme: Image::decode(*logo.light_theme),
                dark_theme: logo.dark_theme.map(|image| Image::decode(*image)),
                monochrome: logo.monochrome.map(|image| Image::decode(*image)),
            }),
        };
        manifest.check(contract != WITHOUT_SIGNATURES)?;
        Ok((manifest, contract))
    }
}

/// The component of an extension with its manifest, right after the header. The functions of the manifest must be
/// those that the code module registers.
pub fn embed(manifest: &Manifest, component: &[u8]) -> Result<Vec<u8>> {
    let parts = Parts::of(component)?;
    if parts.section(MANIFEST_SECTION).is_some() {
        bail!("the component has a manifest already");
    }
    check_registrations(manifest, parts.code.context("the component has no core module")?)?;
    let manifest = manifest.encode(&parts.contract()?)?;
    let mut output = Vec::with_capacity(component.len() + manifest.len() + 32);
    output.extend_from_slice(&component[..8]);
    custom_section(&mut output, MANIFEST_SECTION, &manifest);
    output.extend_from_slice(&component[8..]);
    read(&output).context("reading the manifest back")?;
    Ok(output)
}

/// The manifest of a component, valid, and the version of the contract, which is that of its capability `functions`
/// and of its interfaces.
pub fn read(component: &[u8]) -> Result<(Manifest, String)> {
    let parts = Parts::of(component)?;
    let manifest = parts
        .section(MANIFEST_SECTION)
        .context("the component has no dbdcx-manifest")??;
    let (manifest, version) = Manifest::decode(manifest)?;
    let contract = parts.contract()?;
    if version != contract {
        bail!("the manifest has the functions of contract {version}, but the interfaces are of {contract}");
    }
    Ok((manifest, contract))
}

/// Files by their name.
pub type Files = Vec<(String, Vec<u8>)>;

/// The targets of the registry: a component of a module with a 32-bit or with a 64-bit memory.
pub const TARGETS: [&str; 2] = ["wasm32-wasip1", "wasm64-wasip1"];

/// The files of a release of an extension: of every variant, `<name>-<target>.wasm`. The variants must have the same
/// manifest and the memory of their target, and a tag must be `v<version>` of the manifest.
pub fn package(variants: &[(String, Vec<u8>)], tag: Option<&str>) -> Result<(Manifest, Files)> {
    let mut manifest: Option<Manifest> = None;
    let mut files = Vec::new();
    let mut targets = HashSet::new();
    for (target, component) in variants {
        if !TARGETS.contains(&target.as_str()) {
            bail!("{target} is not a target of the registry: {}", TARGETS.join(", "));
        }
        if !targets.insert(target) {
            bail!("{target} has more than one file");
        }
        let (read, _) = read(component).with_context(|| format!("the file of {target}"))?;
        let memory64 = memory64(Parts::of(component)?.code.context("the component has no core module")?)?;
        if memory64 != (target == "wasm64-wasip1") {
            bail!(
                "the file of {target} has a {}-bit memory",
                if memory64 { 64 } else { 32 }
            );
        }
        match &manifest {
            None => manifest = Some(read),
            Some(first) if *first != read => {
                bail!("the file of {target} has another manifest than the variants before it")
            }
            Some(_) => {}
        }
        let name = format!(
            "{}-{target}.wasm",
            manifest.as_ref().map_or("", |manifest| &manifest.name)
        );
        files.push((name, component.clone()));
    }
    let manifest = manifest.context("no files")?;
    if let Some(tag) = tag.filter(|tag| *tag != format!("v{}", manifest.version)) {
        bail!(
            "the tag is {tag}, but the manifest is of version {0}: its tag is v{0}",
            manifest.version
        );
    }
    files.sort();
    Ok((manifest, files))
}

/// Whether the memory of a module has 64-bit addresses.
fn memory64(module: &[u8]) -> Result<bool> {
    for payload in Parser::new(0).parse_all(module) {
        if let Payload::MemorySection(memories) = payload?
            && let Some(memory) = memories.into_iter().next()
        {
            return Ok(memory?.memory64);
        }
    }
    bail!("the module defines no memory")
}

/// Checks that the functions of the manifest are those that the code module registers.
pub fn check_registrations(manifest: &Manifest, code: &[u8]) -> Result<()> {
    let mut registered = BTreeSet::new();
    let mut found = false;
    for payload in Parser::new(0).parse_all(code) {
        if let Payload::CustomSection(section) = payload? {
            if section.name() != REGISTERED_SECTION {
                continue;
            }
            found = true;
            let text = std::str::from_utf8(section.data()).context("dbdcx-registered is no text")?;
            for line in text
                .split('\n')
                .map(|line| line.trim_matches('\0'))
                .filter(|line| !line.is_empty())
            {
                let (kind, name) = line
                    .split_once(' ')
                    .and_then(|(kind, name)| Some((Kind::parse(kind)?, name)))
                    .with_context(|| format!("dbdcx-registered has the line {line:?}"))?;
                registered.insert((kind, name.to_string()));
            }
        }
    }
    if !found {
        bail!("the module does not list its functions in {REGISTERED_SECTION}: build it with dbdcx_rust or dbdcx_cc");
    }
    let declared: BTreeSet<(Kind, String)> = manifest
        .functions
        .iter()
        .map(|function| (function.kind, function.name.clone()))
        .collect();
    let mut problems = Vec::new();
    for (kind, name) in registered.difference(&declared) {
        problems.push(format!(
            "it registers the {kind} function {name}, which the manifest does not declare"
        ));
    }
    for (kind, name) in declared.difference(&registered) {
        problems.push(format!(
            "the manifest declares the {kind} function {name}, which it does not register"
        ));
    }
    if !problems.is_empty() {
        bail!("the functions differ:\n  {}", problems.join("\n  "));
    }
    Ok(())
}

/// What the manifest needs of a component: its own custom sections, its first core module and the names of its
/// exports.
struct Parts<'a> {
    sections: Vec<(&'a str, &'a [u8])>,
    code: Option<&'a [u8]>,
    exports: Vec<&'a str>,
}

impl<'a> Parts<'a> {
    fn of(component: &'a [u8]) -> Result<Parts<'a>> {
        let mut parts = Parts {
            sections: Vec::new(),
            code: None,
            exports: Vec::new(),
        };
        let mut depth = 0;
        for payload in Parser::new(0).parse_all(component) {
            match payload? {
                Payload::Version { encoding, .. } => {
                    if depth == 0 && encoding != Encoding::Component {
                        bail!("the extension is a core module, not a component");
                    }
                    depth += 1;
                }
                Payload::End(_) => depth -= 1,
                Payload::CustomSection(section) if depth == 1 => parts.sections.push((section.name(), section.data())),
                Payload::ModuleSection { unchecked_range, .. } if parts.code.is_none() => {
                    parts.code = Some(&component[unchecked_range.start as usize..unchecked_range.end as usize]);
                }
                Payload::ComponentExportSection(section) if depth == 1 => {
                    for export in section {
                        parts.exports.push(export?.name.name);
                    }
                }
                _ => {}
            }
        }
        Ok(parts)
    }

    /// The custom section of a name, if the component has it; an error if it has it more than once.
    fn section(&self, name: &str) -> Option<Result<&'a [u8]>> {
        let mut sections = self.sections.iter().filter(|(section, _)| *section == name);
        let (_, data) = sections.next()?;
        Some(match sections.next() {
            Some(_) => Err(anyhow::anyhow!("the component has {name} more than once")),
            None => Ok(*data),
        })
    }

    /// The version of the contract in the names of the exports, e.g. `dbdcx:functions/table-function@0.1.0`.
    fn contract(&self) -> Result<String> {
        let versions: BTreeSet<&str> = self
            .exports
            .iter()
            .filter(|name| name.starts_with("dbdcx:"))
            .filter_map(|name| name.split_once('@').map(|(_, version)| version))
            .collect();
        match versions.into_iter().collect::<Vec<_>>().as_slice() {
            [version] => Ok(version.to_string()),
            [] => bail!("the component exports no interface of dbdcx"),
            versions => bail!(
                "the component exports several versions of the contract: {}",
                versions.join(", ")
            ),
        }
    }
}

/// Appends a custom section.
fn custom_section(output: &mut Vec<u8>, name: &str, data: &[u8]) {
    let mut name_length = Vec::new();
    leb128(&mut name_length, name.len());
    output.push(0);
    leb128(output, name_length.len() + name.len() + data.len());
    output.extend_from_slice(&name_length);
    output.extend_from_slice(name.as_bytes());
    output.extend_from_slice(data);
}

fn leb128(output: &mut Vec<u8>, mut value: usize) {
    loop {
        let byte = (value & 0x7f) as u8;
        value >>= 7;
        if value == 0 {
            output.push(byte);
            return;
        }
        output.push(byte | 0x80);
    }
}

/// A text without trailing whitespace and without blank lines before and after it.
fn tidy(text: &str) -> String {
    let lines: Vec<&str> = text.lines().map(str::trim_end).collect();
    lines.join("\n").trim_matches('\n').to_string()
}

/// The name of an extension, e.g. `excel`: lowercase letters, digits, underscores and hyphens, starting with a
/// letter and not ending with a hyphen, at most 63 characters. Its files are named after it.
fn name(problems: &mut Vec<String>, name: &str) {
    let mut characters = name.chars();
    let valid = matches!(characters.next(), Some('a'..='z'))
        && characters.all(|character| matches!(character, 'a'..='z' | '0'..='9' | '_' | '-'))
        && !name.ends_with('-')
        && name.len() <= 63;
    if !valid {
        problems.push(format!(
            "the name, {name:?}, is not lowercase letters, digits, underscores and hyphens, starting with a letter and not \
             ending with a hyphen, at most 63"
        ));
    }
}

/// An identifier: lowercase letters, digits and underscores, starting with a letter, at most 63 characters.
fn identifier(problems: &mut Vec<String>, what: &str, name: &str) {
    let mut characters = name.chars();
    let valid = matches!(characters.next(), Some('a'..='z'))
        && characters.all(|character| matches!(character, 'a'..='z' | '0'..='9' | '_'))
        && name.len() <= 63;
    if !valid {
        problems.push(format!(
            "{what}, {name:?}, is not lowercase letters, digits and underscores, starting with a letter, at most 63"
        ));
    }
}

/// One line of 1 to 100 characters.
fn line(problems: &mut Vec<String>, what: &str, line: &str) {
    if line.trim().is_empty() || line.contains('\n') || line.chars().count() > 100 {
        problems.push(format!("{what} is not one line of 1 to 100 characters"));
    }
}

/// A text of 1 to 1000 characters.
fn text(problems: &mut Vec<String>, what: &str, text: &str) {
    if text.trim().is_empty() || text.chars().count() > 1000 {
        problems.push(format!("{what} is not 1 to 1000 characters"));
    }
}

/// A version like 1.2.0, maybe with a pre-release, e.g. 1.2.0-rc.1.
fn is_version(version: &str) -> bool {
    let (core, pre_release) = match version.split_once('-') {
        Some((core, pre_release)) => (core, Some(pre_release)),
        None => (version, None),
    };
    let numbers: Vec<&str> = core.split('.').collect();
    numbers.len() == 3
        && numbers
            .iter()
            .all(|number| !number.is_empty() && number.bytes().all(|byte| byte.is_ascii_digit()))
        && pre_release.is_none_or(|pre_release| {
            !pre_release.is_empty()
                && pre_release
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'.')
        })
}

/// Whether an SVG may run JavaScript where a browser shows it as a document: a script, a `javascript:` URL, or an
/// event attribute such as `onload`. In `<img>` nothing of it runs, but a link to the file opens it as a document.
fn has_script(svg: &str) -> bool {
    let svg = svg.to_ascii_lowercase();
    if svg.contains("<script") || svg.contains("javascript:") {
        return true;
    }
    let bytes = svg.as_bytes();
    (1..bytes.len()).any(|start| {
        if !bytes[start - 1].is_ascii_whitespace() || !svg[start..].starts_with("on") {
            return false;
        }
        let rest = &svg[start + 2..];
        let name = rest.bytes().take_while(u8::is_ascii_alphabetic).count();
        name > 0 && rest[name..].trim_start().starts_with('=')
    })
}

/// Whether the file has the text, in upper or lower case like a keyword of CSS.
fn contains(data: &[u8], text: &[u8]) -> bool {
    data.windows(text.len()).any(|window| window.eq_ignore_ascii_case(text))
}

/// The width and the height of a PNG, from its header.
fn png_size(png: &[u8]) -> Option<(u32, u32)> {
    const SIGNATURE: &[u8] = b"\x89PNG\r\n\x1a\n";
    if png.len() < 24 || !png.starts_with(SIGNATURE) || &png[12..16] != b"IHDR" {
        return None;
    }
    let number = |at: usize| u32::from_be_bytes([png[at], png[at + 1], png[at + 2], png[at + 3]]);
    Some((number(16), number(20)))
}

/// Base64 with padding (RFC 4648).
fn base64(data: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut text = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let bits = chunk
            .iter()
            .enumerate()
            .fold(0u32, |bits, (index, byte)| bits | u32::from(*byte) << (16 - 8 * index));
        for index in 0..4 {
            text.push(if index <= chunk.len() {
                char::from(ALPHABET[(bits >> (18 - 6 * index) & 63) as usize])
            } else {
                '='
            });
        }
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    const MANIFEST: &str = r#"
name: sheets
title: Sheets
description: Reads sheets.
version: 1.2.0

functions:
  - name: read_sheet
    kind: table
    description: Reads a sheet.
    parameters:
      - name: source
        kind: external_source
      - name: sheet
        type: varchar
        optional: true
        description: >
          The name of the sheet.
          Without it, the first one.
      - name: range
        type: {name: varchar, length: 20}
        optional: true

  - name: cell
    kind: scalar
    description: A cell.
    parameters:
      - name: rows
        kind: table_input
      - name: column
        type: integer
    returns:
      name: array
      element: {name: numeric, precision: 18, scale: 2}

  - name: cell
    kind: table
    description: The cells.
    parameters: []

examples:
  - title: Read
    description: Reads one.
    function: read_sheet
    statements:
      - |
        SELECT *
        FROM read_sheet('a.xlsx')
          WHERE true

  - title: Cells
    description: All.
    function: cell
    kind: table
    statements:
      - SELECT 2
"#;

    /// The manifest of a `dbdcx.yaml` that names no files.
    fn parse(yaml: &str) -> Result<Manifest> {
        Manifest::parse(yaml, |path| bail!("no file {path}"))
    }

    const SVG_LOGO: &str =
        r#"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24"><circle cx="12" cy="12" r="10"/></svg>"#;

    /// The header of a PNG, which is all that the manifest reads of one.
    fn png(width: u32, height: u32) -> Vec<u8> {
        let mut png = b"\x89PNG\r\n\x1a\n\0\0\0\x0dIHDR".to_vec();
        png.extend(width.to_be_bytes());
        png.extend(height.to_be_bytes());
        png.extend([8, 6, 0, 0, 0]);
        png
    }

    /// The manifest with a logo of files.
    fn with_logo(logo: &str, files: &[(&str, Vec<u8>)]) -> Result<Manifest> {
        Manifest::parse(&format!("{MANIFEST}{logo}"), |path| {
            files
                .iter()
                .find(|(name, _)| *name == path)
                .map(|(_, data)| data.clone())
                .with_context(|| format!("no file {path}"))
        })
    }

    #[test]
    fn logos_are_files_next_to_the_manifest() -> Result<()> {
        let logo = "logo:\n  light_theme: logo.svg\n  dark_theme: ./dark/logo.png\n";
        let manifest = with_logo(
            logo,
            &[("logo.svg", SVG_LOGO.into()), ("./dark/logo.png", png(128, 128))],
        )?;
        let printed = serde_json::to_value(&manifest)?;
        assert_eq!(
            printed["logo"]["light_theme"],
            format!("data:image/svg+xml;base64,{}", base64(SVG_LOGO.as_bytes()))
        );
        assert!(
            printed["logo"]["dark_theme"]
                .as_str()
                .unwrap()
                .starts_with("data:image/png;base64,iVBORw0KGgo")
        );
        let encoded = manifest.encode("0.2.0")?;
        assert_eq!(Manifest::decode(&encoded)?.0, manifest);
        // Without a logo, and without one for a dark theme
        assert_eq!(parse(MANIFEST)?.logo, None);
        let light = with_logo("logo:\n  light_theme: logo.svg\n", &[("logo.svg", SVG_LOGO.into())])?;
        assert_eq!(light.logo.as_ref().unwrap().dark_theme, None);
        assert_eq!(Manifest::decode(&light.encode("0.2.0")?)?.0, light);
        let error = format!("{:#}", with_logo("logo:\n  dark_theme: logo.svg\n", &[]).unwrap_err());
        assert!(error.contains("light_theme"), "{error}");
        Ok(())
    }

    #[test]
    fn monochrome_logos_paint_with_current_color() -> Result<()> {
        let logo = "logo:\n  light_theme: logo.svg\n  monochrome: logo-monochrome.svg\n";
        let files = |name: &'static str, data: Vec<u8>| [("logo.svg", SVG_LOGO.into()), (name, data)];
        let monochrome = SVG_LOGO.replace("r=\"10\"", "r=\"10\" fill=\"currentColor\"");
        let manifest = with_logo(logo, &files("logo-monochrome.svg", monochrome.clone().into()))?;
        assert_eq!(
            serde_json::to_value(&manifest)?["logo"]["monochrome"],
            format!("data:image/svg+xml;base64,{}", base64(monochrome.as_bytes()))
        );
        assert_eq!(Manifest::decode(&manifest.encode("0.3.0")?)?.0, manifest);
        // One in a color of its own, a script, and a PNG
        let png_logo = logo.replace("logo-monochrome.svg", "logo.png");
        for (logo, files, problem) in [
            (
                logo,
                files("logo-monochrome.svg", SVG_LOGO.into()),
                "paints with currentColor",
            ),
            (
                logo,
                files("logo-monochrome.svg", "<svg fill='currentColor' onload='a()'/>".into()),
                "with a script",
            ),
            (
                png_logo.as_str(),
                files("logo.png", png(64, 64)),
                "paints with currentColor",
            ),
        ] {
            let error = format!("{:#}", with_logo(logo, &files).unwrap_err());
            assert!(error.contains(problem), "{problem}: {error}");
        }
        Ok(())
    }

    #[test]
    fn fields_of_a_newer_sdk_are_ignored() -> Result<()> {
        let yaml = format!("{MANIFEST}homepage: https://example.com\nlogo:\n  light_theme: logo.svg\n  sepia: a.svg\n");
        let manifest = Manifest::parse(&yaml, |path| {
            assert_eq!(path, "logo.svg");
            Ok(SVG_LOGO.into())
        })?;
        assert!(manifest.logo.is_some());
        assert_eq!(unknown_fields(&yaml)?, ["homepage", "logo.sepia"]);
        assert!(unknown_fields(MANIFEST)?.is_empty());
        Ok(())
    }

    #[test]
    fn logos_follow_the_rules() {
        let error = |logo: &str, files: &[(&str, Vec<u8>)]| format!("{:#}", with_logo(logo, files).unwrap_err());
        let light = |path: &str| format!("logo:\n  light_theme: {path}\n");
        assert!(error(&light("logo.svg"), &[]).contains("no file logo.svg"));
        assert!(error(&light("logo.gif"), &[]).contains("no .svg or .png"));
        for path in ["../logo.svg", "/logo.svg"] {
            assert!(
                error(&light(path), &[]).contains("not in the directory of dbdcx.yaml"),
                "{path}"
            );
        }
        let problems = [
            ("logo.svg", b"<html></html>".to_vec(), "is no SVG"),
            ("logo.svg", vec![b' '; 70000], "70000 bytes"),
            (
                "logo.svg",
                r#"<svg><script>alert(1)</script></svg>"#.into(),
                "with a script",
            ),
            ("logo.svg", r#"<svg onload="alert(1)"></svg>"#.into(), "with a script"),
            (
                "logo.svg",
                "<svg>\n<a href='JavaScript:alert(1)'/></svg>".into(),
                "with a script",
            ),
            ("logo.png", SVG_LOGO.into(), "is no PNG"),
            ("logo.png", png(64, 32), "64x32 pixels"),
            ("logo.png", png(32, 32), "32x32 pixels"),
        ];
        for (path, data, problem) in problems {
            let error = error(&light(path), &[(path, data)]);
            assert!(error.contains(problem), "{problem}: {error}");
        }
        // Words that begin with "on" are no event attributes
        assert!(
            with_logo(
                &light("logo.svg"),
                &[("logo.svg", "<svg><text>one online</text></svg>".into())]
            )
            .is_ok()
        );
    }

    #[test]
    fn base64_of_rfc_4648() {
        for (data, text) in [
            ("", ""),
            ("f", "Zg=="),
            ("fo", "Zm8="),
            ("foo", "Zm9v"),
            ("foob", "Zm9vYg=="),
            ("foobar", "Zm9vYmFy"),
        ] {
            assert_eq!(base64(data.as_bytes()), text);
        }
    }

    /// A code module that registers functions.
    fn module(registered: &str) -> Vec<u8> {
        let mut module = wasm_encoder::Module::new();
        module.section(&wasm_encoder::CustomSection {
            name: REGISTERED_SECTION.into(),
            data: registered.as_bytes().into(),
        });
        module.finish()
    }

    #[test]
    fn statements_keep_only_their_own_indentation() -> Result<()> {
        let manifest = parse(MANIFEST)?;
        assert_eq!(
            manifest.examples[0].statements,
            ["SELECT *\nFROM read_sheet('a.xlsx')\n  WHERE true"]
        );
        Ok(())
    }

    #[test]
    fn values_are_strings_as_written() -> Result<()> {
        // A YAML reader that guesses types makes 1.10 a number and yes a boolean
        let manifest = parse(
            &MANIFEST
                .replace("version: 1.2.0", "version: 1.10.0")
                .replace("title: Sheets", "title: yes"),
        )?;
        assert_eq!((manifest.version.as_str(), manifest.title.as_str()), ("1.10.0", "yes"));
        let error = format!("{:#}", parse(&format!("{MANIFEST}name: other\n")).unwrap_err());
        assert!(error.contains("duplicate"), "{error}");
        Ok(())
    }

    #[test]
    fn unknown_fields_of_functions_are_errors() {
        let yaml = MANIFEST.replacen("    kind: table\n", "    kind: table\n    license: MIT\n", 1);
        let error = format!("{:#}", parse(&yaml).unwrap_err());
        assert!(error.contains("license"), "{error}");
    }

    #[test]
    fn encodes_and_decodes() -> Result<()> {
        let manifest = parse(MANIFEST)?;
        let encoded = manifest.encode("0.1.0")?;
        assert_eq!(Manifest::decode(&encoded)?, (manifest, "0.1.0".to_string()));
        Ok(())
    }

    #[test]
    fn lists_every_problem() {
        let invalid = MANIFEST
            .replace("name: sheets", "name: Sheets")
            .replace("version: 1.2.0", "version: 1.2")
            .replace("    kind: table\n    statements", "    statements");
        let error = format!("{:#}", parse(&invalid).unwrap_err());
        assert!(error.contains(r#"the name, "Sheets""#), "{error}");
        assert!(error.contains("the version"), "{error}");
        assert!(error.contains("cell is a scalar and a table function"), "{error}");
        // Names of extensions may have hyphens, those of functions not
        assert!(parse(&MANIFEST.replace("name: sheets", "name: dbdcx-sheets")).is_ok());
        let error = format!(
            "{:#}",
            parse(&MANIFEST.replace("name: read_sheet", "name: read-sheet")).unwrap_err()
        );
        assert!(error.contains(r#"a function, "read-sheet""#), "{error}");
    }

    #[test]
    fn new_extensions_have_unique_names() -> Result<()> {
        let mut manifest = parse(MANIFEST)?;
        let error = format!("{:#}", manifest.check_unique_names().unwrap_err());
        assert!(error.contains("cell is a scalar and a table function"), "{error}");
        manifest.functions.retain(|function| function.kind == Kind::Table);
        manifest.check_unique_names()
    }

    #[test]
    fn any_number_of_functions_but_none() -> Result<()> {
        let mut manifest = parse(MANIFEST)?;
        let function = manifest.functions[0].clone();
        manifest.functions = (0..1000)
            .map(|index| Function {
                name: format!("read_{index}"),
                ..function.clone()
            })
            .collect();
        manifest.examples.clear();
        manifest.validate()?;
        let encoded = manifest.encode("0.2.0")?;
        assert_eq!(Manifest::decode(&encoded)?.0, manifest);
        manifest.functions.clear();
        let error = format!("{:#}", manifest.validate().unwrap_err());
        assert!(error.contains("it declares no functions"), "{error}");
        Ok(())
    }

    #[test]
    fn types_are_arrow_fields() -> Result<()> {
        let manifest = parse(MANIFEST)?;
        let returns = manifest.functions[1].returns.as_ref().context("a result type")?;
        let decimal = Field::new("element", DataType::Decimal128(18, 2), true);
        assert_eq!(
            returns.field("result"),
            Field::new("result", DataType::List(Arc::new(decimal)), true)
        );
        let range = manifest.functions[0].parameters[2]
            .data_type
            .as_ref()
            .context("a type")?;
        assert_eq!(range.field("range").metadata()[LENGTH_KEY], "20");
        // Every type of the contract becomes a field and back
        let mut types: Vec<Type> = TYPES.iter().map(|(name, _)| Type::named(name)).collect();
        types.retain(|data_type| data_type.name != "char");
        types.push(Type {
            length: Some(3),
            ..Type::named("char")
        });
        types.push(Type {
            precision: Some(38),
            scale: Some(0),
            ..Type::named("bignumeric")
        });
        types.push(Type {
            element: Some(Box::new(Type {
                element: Some(Box::new(Type::named("json"))),
                ..Type::named("array")
            })),
            ..Type::named("array")
        });
        for data_type in types {
            let mut problems = Vec::new();
            data_type.check(&mut problems, "it");
            assert!(problems.is_empty(), "{problems:?}");
            assert_eq!(Type::decode(&data_type.encode("x")?, "x")?, data_type);
        }
        Ok(())
    }

    #[test]
    fn parameters_have_descriptions() -> Result<()> {
        let manifest = parse(MANIFEST)?;
        let parameters = &manifest.functions[0].parameters;
        let sheet = "The name of the sheet. Without it, the first one.";
        assert_eq!(parameters[1].description.as_deref(), Some(sheet));
        assert_eq!(parameters[2].description, None);
        assert_eq!(Manifest::decode(&manifest.encode("0.3.0")?)?.0, manifest);
        let printed = serde_json::to_value(&manifest)?;
        assert_eq!(printed["functions"][0]["parameters"][1]["description"], sheet);
        assert_eq!(printed["functions"][0]["parameters"][2].get("description"), None);
        let empty = MANIFEST.replace("type: integer", "type: integer\n        description: ''");
        let error = format!("{:#}", parse(&empty).unwrap_err());
        assert!(
            error.contains("the description of parameter column of scalar function cell is not 1 to 1000"),
            "{error}"
        );
        Ok(())
    }

    #[test]
    fn signatures_follow_the_rules() {
        let invalid = MANIFEST
            .replace("type: varchar\n", "type: text\n")
            .replace("kind: table_input", "kind: table_input\n        optional: true")
            .replace("precision: 18", "precision: 40")
            .replace(
                "    returns:\n      name: array",
                "    returns:\n      name: array\n      length: 3",
            );
        let error = format!("{:#}", parse(&invalid).unwrap_err());
        for problem in [
            "the type of parameter sheet of table function read_sheet is no type",
            "parameter rows of scalar function cell is optional, but only scalar",
            "parameter column of scalar function cell is not optional, but follows the optional parameter rows",
            "the result type of scalar function cell is no type",
        ] {
            assert!(error.contains(problem), "{problem}: {error}");
        }
        let error = format!(
            "{:#}",
            parse(&MANIFEST.replace("    returns:\n      name: array", "    other:\n      name: array")).unwrap_err()
        );
        assert!(error.contains("other"), "{error}");
        let without_result = MANIFEST.replace(
            "    returns:\n      name: array\n      element: {name: numeric, precision: 18, scale: 2}\n",
            "",
        );
        let error = format!("{:#}", parse(&without_result).unwrap_err());
        assert!(error.contains("scalar function cell has no result type"), "{error}");
        // Manifests of contract 0.1.0 have no signatures
        let manifest = Manifest {
            functions: parse(MANIFEST)
                .unwrap()
                .functions
                .into_iter()
                .map(|function| Function {
                    parameters: vec![],
                    returns: None,
                    ..function
                })
                .collect(),
            ..parse(MANIFEST).unwrap()
        };
        let encoded = manifest.encode("0.1.0").unwrap();
        assert_eq!(Manifest::decode(&encoded).unwrap().0, manifest);
        assert!(Manifest::decode(&manifest.encode("0.2.0").unwrap()).is_err());
        let error = format!(
            "{:#}",
            parse(&MANIFEST.replace("    parameters: []\n", "")).unwrap_err()
        );
        assert!(error.contains("parameters"), "{error}");
    }

    #[test]
    fn functions_are_those_registered() -> Result<()> {
        let manifest = parse(MANIFEST)?;
        check_registrations(&manifest, &module("table read_sheet\nscalar cell\n\0table cell\n\0"))?;
        let error = format!(
            "{:#}",
            check_registrations(&manifest, &module("table read_sheet\nscalar cell\nscalar other\n")).unwrap_err()
        );
        assert!(error.contains("registers the scalar function other"), "{error}");
        assert!(error.contains("declares the table function cell"), "{error}");
        let error = format!(
            "{:#}",
            check_registrations(&manifest, &wasm_encoder::Module::new().finish()).unwrap_err()
        );
        assert!(error.contains("does not list its functions"), "{error}");
        Ok(())
    }

    /// A component of a world with one table function, `read_sheet`, and its manifest, whose name is `sheets`.
    fn component(memory64: bool) -> Result<Vec<u8>> {
        let mut resolve = wit_parser::Resolve::default();
        let package = resolve.push_str(
            "world.wit",
            "package dbdcx:functions@0.1.0; interface table-function { run: func(); } world extension { export table-function; }",
        )?;
        let world = resolve.select_world(&[package], Some("extension"))?;
        let index = if memory64 {
            wit_component::IndexType::I64
        } else {
            wit_component::IndexType::I32
        };
        let mut module = wit_component::dummy_module(
            &resolve,
            world,
            wit_parser::ManglingAndAbi::Legacy(wit_parser::LiftLowerAbi::Sync),
            index,
        );
        // The registrations that the SDKs record
        use wasm_encoder::Section as _;
        wasm_encoder::CustomSection {
            name: REGISTERED_SECTION.into(),
            data: b"table read_sheet\n".as_slice().into(),
        }
        .append_to(&mut module);
        wit_component::embed_component_metadata(
            &mut module,
            &resolve,
            world,
            wit_component::StringEncoding::UTF8,
            false,
        )?;
        let component = wit_component::ComponentEncoder::default().module(&module)?.encode()?;
        let manifest = parse(
            r#"
name: sheets
title: Sheets
description: Reads sheets.
version: 1.2.0
functions:
  - name: read_sheet
    kind: table
    description: Reads a sheet.
    parameters: []
"#,
        )?;
        embed(&manifest, &component)
    }

    #[test]
    fn packages_the_files_of_a_release() -> Result<()> {
        let file = component(false)?;
        let (manifest, files) = package(&[("wasm32-wasip1".to_string(), file.clone())], Some("v1.2.0"))?;
        assert_eq!(manifest.name, "sheets");
        let names: Vec<&str> = files.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, ["sheets-wasm32-wasip1.wasm"]);
        assert_eq!(files[0].1, file);
        Ok(())
    }

    #[test]
    fn a_release_has_the_tag_of_its_version_and_targets_of_its_memory() -> Result<()> {
        let file = component(false)?;
        let error = format!(
            "{:#}",
            package(&[("wasm32-wasip1".to_string(), file.clone())], Some("v1.3.0")).unwrap_err()
        );
        assert!(error.contains("its tag is v1.2.0"), "{error}");
        let error = format!(
            "{:#}",
            package(&[("wasm64-wasip1".to_string(), file.clone())], None).unwrap_err()
        );
        assert!(error.contains("has a 32-bit memory"), "{error}");
        let error = format!(
            "{:#}",
            package(&[("wasm32-wasip2".to_string(), file)], None).unwrap_err()
        );
        assert!(error.contains("not a target of the registry"), "{error}");
        Ok(())
    }

    #[test]
    fn versions() {
        for version in ["0.1.0", "1.20.3", "1.2.0-rc.1"] {
            assert!(is_version(version), "{version}");
        }
        for version in ["1.2", "v1.2.0", "1.2.x", "1.2.0-", ""] {
            assert!(!is_version(version), "{version}");
        }
    }
}
