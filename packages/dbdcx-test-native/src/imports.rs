//! The functions of `dbdcx:runtime` on wasmtime: the host core's `Imports`, except those of the scheduler.

use std::sync::Arc;

use dbdcx_test_core::interfaces::runtime::scheduler;
use dbdcx_test_core::{Imports, Value};
use wasmtime::{ExternType, Linker, Module, Result, Val, bail};

use crate::Heap;

/// Defines what the module imports of `dbdcx:runtime`, except the scheduler: every instance has its own
/// (`Runtime::instantiate`).
pub(crate) fn define(linker: &mut Linker<()>, module: &Module, heap: &Heap, imports: &Arc<Imports>) -> Result<()> {
    for import in module.imports() {
        let ExternType::Func(ty) = import.ty() else { continue };
        if !import.module().starts_with("dbdcx:runtime/") || import.module() == scheduler::INTERFACE {
            continue;
        }
        let (heap, imports) = (heap.clone(), imports.clone());
        let (interface, name) = (import.module().to_owned(), import.name().to_owned());
        linker.func_new(import.module(), import.name(), ty, move |_, params, results| {
            let argument = |param: &Val| match param {
                Val::I32(value) => Ok(Value::I32(*value as u32)),
                Val::I64(value) => Ok(Value::I64(*value as u64)),
                other => bail!("{interface}#{name} has the argument {other:?}"),
            };
            let arguments = params.iter().map(argument).collect::<Result<Vec<_>>>()?;
            let value = imports.call(&heap, &interface, &name, &arguments)?;
            if let [result] = results {
                *result = Val::I32(value as i32);
            }
            Ok(())
        })?;
    }
    Ok(())
}
