# dbdcx

dbdcx is an SDK for WebAssembly extensions of a SQL engine: scalar and table functions today, further capabilities
later. An extension is a core Wasm module with a manifest, run on a shared heap; functions are operators made of steps that
are worked on in parallel morsels.

## How A Table Function Runs

The host drives a table function through its steps and calls the extension's hooks. Awaited calls may wait on HTTP or
yield; `consume`, `work` and `finish_local_step_state` may also emit output. After an error or a cancellation the
`finish_*` calls are skipped, the `destroy_*` calls are not. The
[functions contract](docs/contract/functions/v0.1.0.md) has the exact rules.

A table function has any number of table inputs. After each step the extension decides which work step comes next:

```python
query = await prepare_query(metadata)
parallel for input in breaking_inputs:            # e.g. the input of a sort, the build side of a join
    await execute_steps(input_step(input))
for input in pipelined_inputs:                    # e.g. the probe side of a join
    await execute_steps(input_step(input))
await execute_steps(await begin_work(query))      # e.g. generate rows, or merge and emit
destroy_query(query)

async def execute_steps(next):
    while next:
        next = await execute_step(next)

async def execute_step(current):
    step = await prepare_step(query, current)
    parallel for index in range(locals):          # the host chooses, at most max_parallelism of the step
        local = await prepare_local_step_state(step, index)
        if current is an input step:
            for batch in batches of this local:
                await consume(local, batch)
        else:
            while not done:
                done = await work(local)
        await finish_local_step_state(local)
        destroy_local_step_state(local)
    next = await finish_step(step)                # the next work step, or none
    destroy_step(step)
    return next
```

For input steps, the database's pipeline drives the loop: its threads call `consume` as batches arrive, and for
pipelined inputs the output flows on in the same pipeline.
