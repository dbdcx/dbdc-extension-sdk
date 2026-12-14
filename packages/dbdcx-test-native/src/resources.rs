//! The functions of the host for the resources of an extension, on the host core's `ResourceTable`.

use std::sync::{Arc, Mutex};

use dbdcx_test_core::{ResourceTable, resource_id};
use wasmtime::error::Context;
use wasmtime::{Caller, Extern, Linker, Module, Result, bail};

use crate::State;

/// Defines what the module imports for its resources: `[resource-new]<name>`, `[resource-rep]<name>` and
/// `[resource-drop]<name>` of the module `[export]<interface>`.
pub(crate) fn define(linker: &mut Linker<State>, module: &Module, table: &Arc<Mutex<ResourceTable>>) -> Result<()> {
    for import in module.imports() {
        let Some(interface) = import.module().strip_prefix("[export]") else {
            continue;
        };
        let table = table.clone();
        let import_name = import.name();
        if let Some(name) = import_name.strip_prefix("[resource-new]") {
            let id = resource_id(interface, name);
            linker.func_wrap(import.module(), import_name, move |address: u32| -> u32 {
                table.lock().unwrap().insert(&id, address)
            })?;
        } else if let Some(name) = import_name.strip_prefix("[resource-rep]") {
            let id = resource_id(interface, name);
            linker.func_wrap(import.module(), import_name, move |handle: u32| -> Result<u32> {
                Ok(table.lock().unwrap().address(&id, handle)?)
            })?;
        } else if let Some(name) = import_name.strip_prefix("[resource-drop]") {
            // The extension drops a resource that it did not return
            let (id, destructor) = (resource_id(interface, name), format!("{interface}#[dtor]{name}"));
            let drop = move |mut caller: Caller<'_, State>, handle: u32| -> Result<()> {
                let address = table.lock().unwrap().remove(&id, handle)?;
                let destructor = caller
                    .get_export(&destructor)
                    .and_then(Extern::into_func)
                    .with_context(|| format!("export {destructor}"))?;
                destructor.typed::<u32, ()>(&caller)?.call(&mut caller, address)
            };
            linker.func_wrap(import.module(), import_name, drop)?;
        } else {
            bail!("unknown import {} of {}", import_name, import.module());
        }
    }
    Ok(())
}

/// Defines the same for a component: the trampoline keeps addresses, and wasmtime its handles. The module returns every
/// resource that it creates, so it drops none itself.
pub(crate) fn define_addresses(linker: &mut Linker<State>, module: &Module) -> Result<()> {
    for import in module
        .imports()
        .filter(|import| import.module().starts_with("[export]"))
    {
        if import.name().starts_with("[resource-drop]") {
            let name = import.name().to_owned();
            linker.func_wrap(import.module(), import.name(), move |_: u32| -> Result<()> {
                bail!("the extension called {name} for a resource that it did not return")
            })?;
        } else {
            linker.func_wrap(import.module(), import.name(), |address: u32| address)?;
        }
    }
    Ok(())
}
