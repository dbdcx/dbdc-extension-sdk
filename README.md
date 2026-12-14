# dbdcx

dbdcx is an SDK for WebAssembly extensions of a SQL engine: scalar and table functions today, further capabilities
later. An extension is a core Wasm module with a manifest, run on a shared heap; functions are made of steps that
are worked on in parallel morsels.

## Getting Started

With Node.js and Bazel installed, run these steps from the repository root.

1. Install pnpm with `npm install --global pnpm` or `brew install pnpm`.
2. Install the JavaScript dependencies with `pnpm install`.
3. Build the SDK packages with `bazel build //packages/...`.

## How A Table Function Runs

The host drives a function through typed resources, which are WIT interfaces
([`spec/functions/functions.wit`](spec/functions/functions.wit)): an executor makes its steps, a step its locals.
Awaited calls may wait on HTTP or yield: the function returns, and the host continues it with its `-resume`, on any
thread. `consume`, `work` and the `finish` of a local may also emit output. After an error or a cancellation the
`finish` calls are skipped, and the resources are dropped. The [functions contract](docs/contract/functions/v0.1.0.md)
has the exact rules.

A table function has any number of table inputs. After each step the extension decides which work step comes next:

```python
executor = Executor(metadata)
await executor.prepare()
parallel for input in breaking_inputs:            # e.g. the input of a sort, the build side of a join
    await execute_work_steps(await execute_input_step(input))
for input in pipelined_inputs:                    # e.g. the probe side of a join
    await execute_work_steps(await execute_input_step(input))
await execute_work_steps(await executor.begin_work())  # e.g. generate rows, or merge and emit

async def execute_input_step(input):
    step = executor.create_input_step(input)
    await step.prepare()
    parallel for index in range(locals):          # the host chooses, one if the input is serial
        local = step.create_local(index)
        await local.prepare()
        for batch in batches of this local:
            await local.consume(batch)
        await local.finish()
    return await step.finish()                    # a work step, or none

async def execute_work_steps(step):
    while step:
        await step.prepare()
        parallel for index in range(locals):      # the host chooses, one if the step is serial
            local = step.create_local(index)
            await local.prepare()
            while more:
                more = await local.work()
            await local.finish()
        step = await step.finish()                # the next work step, or none
```

A scalar function has one step, whose locals `evaluate` batches.

For input steps, the database's pipeline drives the loop: its threads call `consume` as batches arrive, and for
pipelined inputs the output flows on in the same pipeline.
