//! The bindings for extensions in C++: C, by wit-bindgen. Its generator for C++ expects one class per resource that the
//! author of the extension writes, but the SDK implements the resources for all of them.

use std::path::Path;

use anyhow::{Context, Result, ensure};
use wit_bindgen_core::Files;
use wit_bindgen_core::wit_parser::{Resolve, WorldId};

const RETURN_AREA: &str = "static uint8_t RET_AREA[";

/// What follows refers to an object file with the types of the world, for the tools that make components.
const COMPONENT_TYPE: &str = "// Ensure that the *_component_type.o object is linked in";

/// Makes the static area for returned records thread-local, like `guest` does for Rust, and removes the reference to the
/// object file.
fn adapt(code: &str) -> Result<String> {
    ensure!(
        code.matches(RETURN_AREA).count() == 1,
        "wit-bindgen generates other code for returned records: {RETURN_AREA:?} is not there once"
    );
    let (code, _) = code
        .split_once(COMPONENT_TYPE)
        .context("wit-bindgen generates other code for the types of the world")?;
    let thread_local = RETURN_AREA.replace("static", "static _Thread_local");
    Ok(code.replace(RETURN_AREA, &thread_local))
}

/// Writes `<output>.c` and `<output>.h`. The name of the file is the prefix of the types.
pub fn generate(resolve: &mut Resolve, world: WorldId, output: &Path) -> Result<()> {
    let name = output.file_name().and_then(|name| name.to_str());
    let options = wit_bindgen_c::Opts {
        no_object_file: true,
        rename_world: Some(name.context("the output has no name")?.into()),
        ..Default::default()
    };
    let mut files = Files::default();
    options.build().generate(resolve, world, &mut files)?;
    for extension in ["c", "h"] {
        let path = output.with_extension(extension);
        let file = path.file_name().and_then(|name| name.to_str()).unwrap_or_default();
        let generated = files.iter().find(|(generated, _)| *generated == file);
        let (_, code) = generated.with_context(|| format!("wit-bindgen generated no {file}"))?;
        let code = std::str::from_utf8(code)?;
        let code = if extension == "c" {
            adapt(code)?
        } else {
            code.to_owned()
        };
        std::fs::write(&path, code).with_context(|| path.display().to_string())?;
    }
    Ok(())
}
