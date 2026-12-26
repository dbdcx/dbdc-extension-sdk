// The sites of the browser test host, one per page in DBDCX_PAGE: static bundles with relative paths, so they run from the
// Bazel driver and from GitHub Pages alike. Workers are ES modules; the instance workers are nested in the host worker.
import { defineConfig } from 'vite';
import path from 'node:path';

const root = process.cwd();
const page = process.env.DBDCX_PAGE ?? 'index.html';
const isolation = {
    'Cross-Origin-Opener-Policy': 'same-origin',
    'Cross-Origin-Embedder-Policy': 'require-corp',
};

export default defineConfig({
    root,
    base: './',
    // The extension module and the mock pages of the host's own tests, staged by Bazel
    publicDir: page === 'index.html' ? path.resolve(root, 'public') : false,
    plugins: [{
        // Bazel stages the sources as symlinks; keep the HTML entry where it is
        name: 'bazel-preserve-html-entry-symlinks',
        enforce: 'pre',
        resolveId(id) {
            if (id.endsWith('.html') && path.isAbsolute(id)) return id;
        },
    }],
    build: {
        target: 'es2022',
        rolldownOptions: page === 'hyper_tests.html' ? {
            // apache-arrow by a name that the import map of the page knows, with all its exports
            input: { page: path.resolve(root, page), arrow: path.resolve(root, 'src/arrow.ts') },
            preserveEntrySignatures: 'strict',
            output: { entryFileNames: ({ name }) => (name === 'arrow' ? 'arrow.js' : 'assets/[name]-[hash].js') },
        } : { input: path.resolve(root, page) },
    },
    // The package as npm has it, built by Bazel
    resolve: { alias: { '@dbdcx/loader': path.resolve(root, '../dbdcx-loader/package/index.js') } },
    worker: { format: 'es' },
    server: { headers: isolation },
    preview: { headers: isolation },
});
