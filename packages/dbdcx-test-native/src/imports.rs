//! The functions that an extension imports on wasmtime: the host core's `Imports`, except those of the scheduler and WASI.

use std::sync::Arc;

use dbdcx_test_core::interfaces::runtime::scheduler;
use dbdcx_test_core::{Imports, Value};
use wasmtime::{Caller, ExternType, Linker, Module, Result, Val, bail};

use crate::{Heap, State};

/// Defines what the module imports of `dbdcx:runtime` and `dbdcx:functions`, except the scheduler.
pub(crate) fn define(linker: &mut Linker<State>, module: &Module, heap: &Heap, imports: &Arc<Imports>) -> Result<()> {
    for import in module.imports() {
        let ExternType::Func(ty) = import.ty() else { continue };
        if !import.module().starts_with("dbdcx:") || import.module() == scheduler::INTERFACE {
            continue;
        }
        let (heap, imports) = (heap.clone(), imports.clone());
        let (interface, name) = (import.module().to_owned(), import.name().to_owned());
        let call = move |caller: Caller<'_, State>, params: &[Val], results: &mut [Val]| {
            let argument = |param: &Val| match param {
                Val::I32(value) => Ok(Value::I32(*value as u32)),
                Val::I64(value) => Ok(Value::I64(*value as u64)),
                other => bail!("{interface}#{name} has the argument {other:?}"),
            };
            let arguments = params.iter().map(argument).collect::<Result<Vec<_>>>()?;
            let value = imports.call(caller.data().index, &heap, &interface, &name, &arguments)?;
            if let [result] = results {
                *result = Val::I32(value as i32);
            }
            Ok(())
        };
        linker.func_new(import.module(), import.name(), ty, call)?;
    }
    Ok(())
}
