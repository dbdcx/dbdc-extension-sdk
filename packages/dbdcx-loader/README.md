# @dbdcx/loader

Runs dbdcx extensions in browsers, Node.js and other JavaScript runtimes. An extension is a WebAssembly component; this
package runs its code module with glue that it brings for each version of the contract, and with a WASI of its own. No
JavaScript comes from the extension, so pages need no `'unsafe-eval'`, only `'wasm-unsafe-eval'`.

```js
import { loadStreaming } from '@dbdcx/loader';

const extension = await loadStreaming(fetch('extension.wasm'));
console.log(extension.contract); // e.g. 0.1.0
const instance = await extension.instantiate({
    'dbdcx:runtime/tasks': { produceMorsel, takeResult }, // Released contracts through 0.2.0
    'dbdcx:runtime/scheduler': { shouldYield },
    'dbdcx:runtime/logging': { log },
    'dbdcx:runtime/http': { start, getResponse, readBody, close },
    'dbdcx:runtime/external-sources': { RandomReader, StreamReader, PendingRead, PendingSkip, openRandomReader, … },
    'dbdcx:functions/execution': { reportMetrics },
});
const planner = new instance.tableFunction.Planner(metadata);
```

`loadStreaming` compiles the code module of the extension while it downloads, and does not download the rest of the
component after it; `load` takes the bytes of the component.

An extension is compiled once for several workers: post `extension.module` to each of them, and `fromModule(module)`
there gives the extension again, without compiling it. Each worker then instantiates it with its own functions of the
host; every instance has a memory and a WASI of its own.

`contracts` lists the versions of the contract that this release runs. The host implements the interfaces of
`dbdcx:runtime` and `dbdcx:functions` for each of them; the WIT and the documents of every version are in the
[SDK](https://github.com/dbdcx/dbdc-extension-sdk) (`spec/released/<version>/`, `docs/contract/`).

The glue of each version is loaded when an extension of that version is, so bundlers such as Vite, esbuild and webpack
put it in chunks of its own, and a page downloads only the versions that it runs.

WASI gives an instance clocks and random bytes, and writes its stdout and stderr to `options.output` of `instantiate`,
the console by default. It has no environment variables, arguments, stdin, files or terminal, also in Node.js.

## Versions

`latest` is the last release, `next` the last commit of main, as `<version>-main.<run>`. A release runs every released
version of the contract; a build of main also runs the draft of the next one, whose interfaces still change.
