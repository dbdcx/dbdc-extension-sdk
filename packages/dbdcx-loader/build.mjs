// Makes the folder of @dbdcx/loader, `package` next to <references>: node build.mjs <references> <file>...
//
// <references> has the reference component of each version of the contract, `<version>.wasm`
// (//packages/dbdcx-loader-contract). jco transpiles each into glue/<version>/: extension.js with the types of its
// imports and exports (extension.d.ts, interfaces/), and modules.js with the helper modules (the adapter of WASI and
// those of the glue), in base64 so that every runtime loads them alike. The code module of the reference is left out:
// the loader gives the glue the code module of the extension. The files are the sources and the package.json of the
// package.
import { mkdir, readFile, readdir, writeFile } from 'node:fs/promises';
import { basename, dirname, join } from 'node:path';
import { transpile } from '@bytecodealliance/jco';

// The paths are root paths; js_run_binary runs this in the output tree, where those of other repositories, e.g. the
// SDK as a dependency of an extension's repository (`../dbdcx+/...`), are in external/
const inTree = path => (path.startsWith('../') ? join('external', path.slice(3)) : path);
const [references, ...files] = process.argv.slice(2).map(inTree);
const output = join(dirname(references), 'package');
const CODE_MODULE = 'extension.core.wasm';

// The glue without two fallbacks that never run in the loader, which bundlers would follow: fetching a core module next
// to the glue (the loader always passes getCoreModule), for which webpack copies every file of the glue's folder, and
// importing node:fs/promises for nodejsCompat, which is off. Each must occur once, so that a new jco is looked at.
function withoutFallbacks(glue) {
    const fallbacks = [
        [/getCoreModule\|\|=[\w$]+=>[\w$]+\([\w$]+,new URL\(`\.\/`\+[\w$]+,import\.meta\.url\)\)/g, 'getCoreModule'],
        [/import\(([\w$]+)\.href\)/g, 'Promise.reject(Error(`no ${$1.href}`))'],
    ];
    for (const [pattern, replacement] of fallbacks) {
        const found = glue.match(pattern)?.length ?? 0;
        if (found !== 1) throw new Error(`the glue has ${pattern} ${found} times, not once`);
        glue = glue.replace(pattern, replacement);
    }
    if (/import\.meta|import\(/.test(glue)) throw new Error('the glue has another import.meta or import()');
    return glue;
}

await mkdir(output, { recursive: true });
// Copied by content: the sources are read-only
for (const file of files) await writeFile(join(output, basename(file)), await readFile(file));

const versions = (await readdir(references)).filter(name => name.endsWith('.wasm')).map(name => name.slice(0, -5));
versions.sort((a, b) => a.localeCompare(b, 'en', { numeric: true }));
for (const version of versions) {
    const { files: glue } = await transpile(await readFile(join(references, `${version}.wasm`)), {
        name: 'extension',
        instantiation: 'async',
        nodejsCompat: false,
        minify: true,
        quiet: true,
    });
    const folder = join(output, 'glue', version);
    await mkdir(folder, { recursive: true });
    const modules = {};
    for (const [name, bytes] of Object.entries(glue)) {
        // The glue
        if (name === 'extension.js') await writeFile(join(folder, name), withoutFallbacks(Buffer.from(bytes).toString()));
        else if (name.endsWith('.d.ts')) {
            // The types of the version's imports and exports
            await mkdir(dirname(join(folder, name)), { recursive: true });
            await writeFile(join(folder, name), bytes);
        } else if (name.endsWith('.wasm') && name !== CODE_MODULE) modules[name] = Buffer.from(bytes).toString('base64');
        else if (name !== CODE_MODULE) throw new Error(`jco made ${name}, which the loader does not know`);
    }
    await writeFile(join(folder, 'modules.js'), `export const modules = ${JSON.stringify(modules, null, 4)};\n`);
}

const entries = versions.map(
    version =>
        `    '${version}': async () => {\n` +
        `        const [{ instantiate }, { modules }] = await Promise.all([\n` +
        `            import('./glue/${version}/extension.js'),\n` +
        `            import('./glue/${version}/modules.js'),\n` +
        `        ]);\n` +
        `        return { instantiate, modules };\n` +
        `    },\n`,
);
await writeFile(
    join(output, 'contracts.js'),
    `// The glue of each version of the contract, loaded when an extension needs it.\nexport const CONTRACTS = {\n${entries.join('')}};\n`,
);
const manifest = JSON.parse(await readFile(join(output, 'package.json'), 'utf8'));
manifest.files = ['*.js', '*.d.ts', 'glue/'];
await writeFile(join(output, 'package.json'), `${JSON.stringify(manifest, null, 4)}\n`);
console.log(`@dbdcx/loader ${manifest.version}: contracts ${versions.join(', ')}`);
