const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');

const root = path.resolve(__dirname, '../..');
const types = { '.html': 'text/html', '.js': 'text/javascript', '.css': 'text/css', '.md': 'text/plain', '.py': 'text/plain' };

http.createServer((request, response) => {
  let pathname;
  try {
    pathname = decodeURIComponent(new URL(request.url, 'http://localhost').pathname);
  } catch {
    response.writeHead(400).end();
    return;
  }
  if (pathname === '/') {
    response.writeHead(302, { Location: '/docs/interactive-lifecycle/#startup' }).end();
    return;
  }
  let file = path.resolve(root, '.' + pathname);
  if (!file.startsWith(root + path.sep)) {
    response.writeHead(403).end();
    return;
  }
  fs.stat(file, (error, stat) => {
    if (error) {
      response.writeHead(404).end();
      return;
    }
    if (stat.isDirectory()) file = path.join(file, 'index.html');
    fs.readFile(file, (readError, content) => {
      if (readError) {
        response.writeHead(404).end();
        return;
      }
      response.writeHead(200, {
        'Content-Type': (types[path.extname(file)] || 'application/octet-stream') + '; charset=utf-8',
        'Cache-Control': 'no-store',
      }).end(content);
    });
  });
}).listen(8767, '127.0.0.1', () => {
  console.log('Lifecycle graph: http://127.0.0.1:8767/');
});
