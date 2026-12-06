// The tests of the browser test host.

import { runMocha } from '../src/mocha';

runMocha(async () => {
    for (const load of Object.values(import.meta.glob('./**/*.test.ts'))) await load();
});
