// The site of the browser test host: a static bundle with relative paths, so it runs from the Bazel driver and from
// GitHub Pages alike. Workers are ES modules; the instance workers are nested in the host worker.
import { defineConfig } from 'vite';
import path from 'node:path';

const root = process.cwd();
const isolation = {
    'Cross-Origin-Opener-Policy': 'same-origin',
    'Cross-Origin-Embedder-Policy': 'require-corp',
};

export default defineConfig({
    root,
    base: './',
    // The extension module and the mock pages, staged by Bazel
    publicDir: path.resolve(root, 'public'),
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
        rolldownOptions: { input: path.resolve(root, 'index.html') },
    },
    worker: { format: 'es' },
    server: { headers: isolation },
    preview: { headers: isolation },
});
