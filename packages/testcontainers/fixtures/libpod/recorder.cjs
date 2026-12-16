const { once } = require("node:events");
const { createServer, request } = require("node:http");

function nativePath(target) {
  const path = target.split("?", 1)[0];
  if (!/^\/(?:v\d+\.\d+(?:\.\d+)?\/)?libpod\/[a-zA-Z0-9._~:@%/-]+$/.test(path)) return;
  try {
    const decoded = decodeURIComponent(path);
    if (!/[\\%\x00-\x1f]/.test(decoded) && !decoded.split("/").some((part) => part === "." || part === "..")) {
      return path;
    }
  } catch {
    return;
  }
}

exports.listen = async function listen(socket, upstream) {
  const routes = [];
  const refusals = new Set();
  const completed = [];
  const receipts = new Map();
  const sockets = new Set();
  const server = createServer({ headersTimeout: 5000, requestTimeout: 30000 }, forward);
  server.on("connection", track);
  server.on("upgrade", forward);
  server.on("connect", forward);
  server.listen(socket);
  await once(server, "listening");

  function track(connection) {
    sockets.add(connection);
    connection.on("error", () => connection.destroy());
    const timer = setTimeout(() => connection.destroy(), 120000);
    connection.once("close", () => {
      clearTimeout(timer);
      sockets.delete(connection);
    });
  }

  function forward(req, dest, head) {
    const path = nativePath(req.url);
    const size = Number(req.headers["content-length"] ?? 0);
    if (
      !path ||
      req.method === "CONNECT" ||
      routes.length >= 4096 ||
      (head && (req.headers["transfer-encoding"] || size > 65536 || head.length > size))
    ) {
      if (routes.at(-1) !== "REJECTED") routes.push("REJECTED");
      if (head) dest.end("HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n");
      else dest.writeHead(403, { connection: "close" }).end();
      return;
    }
    routes.push(`${req.method} ${path}`);
    const headers = { ...req.headers, host: "localhost", connection: head ? "Upgrade" : "close" };
    const out = request({ socketPath: upstream, path: req.url, method: req.method, headers, agent: false });
    out.on("socket", track);
    out.on("error", (error) => {
      if (!dest.destroyed) console.error(`Upstream ${req.method} ${path}: ${error.code}`);
      dest.destroy();
    });
    dest.on("close", () => out.destroy());
    out.on("response", (res) => {
      res.on("error", (error) => {
        if (!dest.destroyed) console.error(`Upstream response ${req.method} ${path}: ${error.code}`);
        dest.destroy();
      });
      if (!head) dest.once("finish", () => completed.push(`${req.method} ${path} ${res.statusCode}`));
      const creation = path.match(/\/libpod\/(networks|volumes)\/create$/);
      if (creation && req.method === "POST" && res.statusCode < 300) {
        let body = "";
        res.on("data", (chunk) => {
          if (body.length <= 65536) body += chunk;
        });
        res.once("end", () => {
          if (body.length > 65536) return;
          try {
            const receipt = JSON.parse(body);
            const key = `${creation[1]}/${receipt.name ?? receipt.Name}`;
            receipts.set(key, receipts.has(key) ? null : receipt);
          } catch {
            // A missing or ambiguous receipt fails the fixture's identity check.
          }
        });
      }
      if (req.method === "DELETE") {
        const resource = path.split("/libpod/")[1];
        let report = "";
        res.on("data", (chunk) => { report += chunk; });
        res.on("end", () => {
          if (res.statusCode === 409 || res.statusCode === 500 || (res.statusCode === 200 && /"Err"\s*:\s*(?!null)["{]/i.test(report))) {
            refusals.add(resource);
          }
        });
      }
      if (head) dest.write(`HTTP/1.1 ${res.statusCode} ${res.statusMessage}\r\nConnection: close\r\n\r\n`);
      else dest.writeHead(res.statusCode, res.headers);
      res.pipe(dest);
    });
    out.on("upgrade", (res, peer, remainder) => {
      if (!head) return peer.destroy();
      dest.write(`HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: ${res.headers.upgrade}\r\n\r\n`);
      dest.write(remainder);
      dest.pipe(peer).pipe(dest);
      dest.on("close", () => peer.destroy());
      peer.on("close", () => dest.destroy());
    });
    if (!head && size > 0 && size <= 65536 && req.headers["content-type"] === "application/json") {
      const chunks = [];
      req.on("data", (chunk) => chunks.push(chunk));
      req.once("end", () => out.end(Buffer.concat(chunks)));
      req.once("aborted", () => out.destroy());
      return;
    }
    if (!head) return req.pipe(out);
    if (head.length === size) return out.end(head);
    let remaining = size - head.length;
    out.write(head);
    dest.on("data", function body(chunk) {
      remaining -= chunk.length;
      if (remaining < 0) return dest.destroy();
      if (remaining > 0) return out.write(chunk);
      dest.off("data", body);
      dest.pause();
      out.end(chunk);
    });
  }

  return {
    routes,
    refusals,
    completed,
    receipts,
    async close() {
      for (const connection of sockets) connection.destroy();
      await new Promise((resolve) => server.close(resolve));
    },
  };
};
