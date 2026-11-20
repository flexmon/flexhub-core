// Static server for browser tests that need a cross-origin isolated page (shared
// wasm memory): every response carries COOP same-origin + COEP require-corp.
import { createReadStream, existsSync, statSync } from 'node:fs';
import { createServer } from 'node:http';
import { extname, resolve } from 'node:path';

const TYPES = { '.js': 'text/javascript', '.wasm': 'application/wasm', '.json': 'application/json', '.html': 'text/html' };
const ISOLATION = { 'Cross-Origin-Opener-Policy': 'same-origin', 'Cross-Origin-Embedder-Policy': 'require-corp' };

/**
 * @param {Object<string, string>} mounts — URL prefix ('/pkg/') → directory
 * @param {Object<string, string>} pages — path ('/t.html') → HTML
 * @returns {Promise<{url: string, close: () => void}>}
 */
export async function serveIsolated(mounts, pages = {}) {
  const server = createServer((req, res) => {
    const path = new URL(req.url, 'http://x').pathname;
    if (pages[path]) return res.writeHead(200, { ...ISOLATION, 'Content-Type': 'text/html' }).end(pages[path]);
    const prefix = Object.keys(mounts).find((p) => path.startsWith(p));
    const root = prefix && mounts[prefix];
    const file = root && resolve(root, decodeURIComponent(path.slice(prefix.length)));
    if (!file || !file.startsWith(root) || !existsSync(file) || !statSync(file).isFile()) return res.writeHead(404, ISOLATION).end();
    res.writeHead(200, { ...ISOLATION, 'Content-Type': TYPES[extname(file)] || 'application/octet-stream' });
    createReadStream(file).pipe(res);
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  return { url: `http://127.0.0.1:${server.address().port}`, close: () => server.close() };
}
