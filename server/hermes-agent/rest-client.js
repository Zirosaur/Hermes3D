/**
 * Minimal REST client for the hermes-agent dashboard API, used by the bridge
 * for the surfaces JSON-RPC does not cover (config, profile fleet, agent
 * files, cron jobs, skills, usage analytics).
 *
 * Deliberately mirrors the board client in kanban.js rather than using fetch:
 *  - the same origin/token as the JSON-RPC gateway, behind Tailscale Serve;
 *  - the loopback Host fallback the WebSocket client negotiated, because the
 *    loopback-bound serve rejects the tailnet Host;
 *  - a manual Host header, which fetch forbids overriding.
 *
 * TLS: when the loopback fallback is in play the connection still goes to the
 * tailnet hostname, so SNI must name that hostname while the Host header says
 * localhost. Passing only `servername` (the way the profile-roster loader
 * does) keeps certificate validation against the real name.
 *
 * The profile roster loader in bridge.js predates this module and keeps its
 * own inline request; new code should go through here.
 */

const http = require("node:http");
const https = require("node:https");

const REQUEST_TIMEOUT_MS = 15_000;

/** ws(s):// gateway URL -> the http(s) origin serving the dashboard API. */
const restOriginFromWsUrl = (wsUrl) => {
  const parsed = new URL(String(wsUrl));
  const protocol =
    parsed.protocol === "wss:" || parsed.protocol === "https:" ? "https:" : "http:";
  return { protocol, hostname: parsed.hostname, port: parsed.port };
};

/**
 * One JSON request -> parsed body.
 *
 * @param {object} opts
 * @param {string} opts.wsUrl gateway URL (ws/wss) the bridge connects with
 * @param {string} [opts.token] dashboard session token
 * @param {boolean} [opts.useLoopbackHost] send `Host: localhost`
 * @param {string} opts.method HTTP method
 * @param {string} opts.path absolute path incl. query, e.g. "/api/config?profile=coder"
 * @param {*} [opts.body] JSON body (omit for bodyless requests)
 * @param {number} [opts.timeoutMs]
 * @returns Promise<*> parsed JSON body ({} for an empty 2xx body)
 */
const restRequest = ({ wsUrl, token, useLoopbackHost, method, path, body, timeoutMs }) =>
  new Promise((resolve, reject) => {
    let origin;
    try {
      origin = restOriginFromWsUrl(wsUrl);
    } catch (err) {
      reject(err);
      return;
    }
    const transport = origin.protocol === "https:" ? https : http;
    const payload = body === undefined || body === null ? null : JSON.stringify(body);
    const request = transport.request(
      {
        protocol: origin.protocol,
        hostname: origin.hostname,
        // SNI/cert validation against the real tailnet name even when the
        // Host header is overridden to loopback.
        servername: origin.hostname,
        port: origin.port || undefined,
        method,
        path,
        headers: {
          Accept: "application/json",
          Connection: "close",
          ...(typeof token === "string" && token.trim()
            ? { Authorization: `Bearer ${token.trim()}` }
            : {}),
          ...(payload
            ? {
                "Content-Type": "application/json",
                "Content-Length": Buffer.byteLength(payload),
              }
            : {}),
          ...(useLoopbackHost ? { Host: "localhost" } : {}),
        },
      },
      (response) => {
        const chunks = [];
        response.on("data", (chunk) => chunks.push(chunk));
        response.on("end", () => {
          const text = Buffer.concat(chunks).toString("utf8");
          const statusCode = response.statusCode ?? 0;
          if (statusCode < 200 || statusCode >= 300) {
            let detail = text.slice(0, 300);
            try {
              const parsed = JSON.parse(text);
              detail = parsed?.detail ?? parsed?.error ?? detail;
              if (typeof detail !== "string") detail = JSON.stringify(detail);
            } catch {}
            const err = new Error(`hermes-agent API responded with HTTP ${statusCode}: ${detail}`);
            err.statusCode = statusCode;
            reject(err);
            return;
          }
          try {
            resolve(text ? JSON.parse(text) : {});
          } catch {
            reject(new Error("hermes-agent API returned invalid JSON."));
          }
        });
      },
    );
    request.setTimeout(timeoutMs ?? REQUEST_TIMEOUT_MS, () => {
      request.destroy(new Error("hermes-agent API request timed out."));
    });
    request.on("error", reject);
    if (payload) request.write(payload);
    request.end();
  });

module.exports = {
  REQUEST_TIMEOUT_MS,
  restOriginFromWsUrl,
  restRequest,
};
