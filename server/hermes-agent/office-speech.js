/**
 * Subscriber for agent turns published by the office bridge plugin.
 *
 * A hermes-agent backend delivers message events only to the client that
 * submitted the prompt, so an office watching from the outside never sees the
 * chatter when you talk to your agents somewhere else — the desktop app, the
 * TUI, the CLI. The companion plugin in `plugins/hermes3d-office-bridge`
 * republishes each finished turn on the backend's event bus; this reads that
 * bus and hands the turns to the bridge.
 *
 * The subscription is entirely optional. A backend without the plugin simply
 * never publishes, so the office behaves exactly as it did before. Connection
 * failures retry quietly rather than disturbing the gateway session.
 */

const { WebSocket } = require("ws");

/** Where the dashboard fans published frames out to subscribers. */
const HERMES_AGENT_EVENTS_PATH = "/api/events";

/** Must match the plugin's default and the backend's channel-name rules. */
const DEFAULT_CHANNEL = "hermes3d";

const RECONNECT_BACKOFF_MS = [1_000, 2_000, 5_000, 15_000, 30_000];

/** Frame shapes the plugin emits; anything else on the channel is ignored. */
const FRAME_KIND = "agent.turn";
const FRAME_TURN_START_KIND = "agent.turn.start";
const FRAME_TURN_END_KIND = "agent.turn.end";

/**
 * A turn older than this is dropped. Reconnecting can deliver a backlog, and
 * replaying stale speech would huddle idle characters for no reason.
 */
const MAX_TURN_AGE_MS = 20_000;

/** Same loopback-Host fallback the JSON-RPC client uses; see its rationale. */
const LOOPBACK_HOST_HEADER = "localhost";

const buildEventsUrl = (baseUrl, token, channel) => {
  const raw = typeof baseUrl === "string" ? baseUrl.trim() : "";
  if (!raw) throw new Error("hermes-agent URL is empty.");

  const parsed = new URL(raw);
  if (parsed.protocol === "https:") parsed.protocol = "wss:";
  else if (parsed.protocol === "http:") parsed.protocol = "ws:";
  else if (parsed.protocol !== "ws:" && parsed.protocol !== "wss:") {
    throw new Error(`Unsupported scheme "${parsed.protocol}" for a hermes-agent URL.`);
  }

  parsed.pathname = HERMES_AGENT_EVENTS_PATH;
  parsed.searchParams.set("channel", channel || DEFAULT_CHANNEL);
  if (typeof token === "string" && token.trim()) {
    parsed.searchParams.set("token", token.trim());
  }
  return parsed.toString();
};

const redactUrl = (url) => String(url).replace(/([?&]token=)[^&]*/gi, "$1***");

/**
 * Validate one published frame.
 *
 * Returns null for anything that is not a well-formed, recent turn: the
 * channel is shared, so unrelated or malformed traffic must not reach the
 * office.
 */
const parseTurnFrame = (raw, nowMs = Date.now()) => {
  let frame;
  try {
    frame = JSON.parse(typeof raw === "string" ? raw : String(raw));
  } catch {
    return null;
  }
  if (!frame || typeof frame !== "object") return null;
  if (
    frame.kind !== FRAME_KIND &&
    frame.kind !== FRAME_TURN_START_KIND &&
    frame.kind !== FRAME_TURN_END_KIND
  ) return null;

  const profile = typeof frame.profile === "string" ? frame.profile.trim() : "";
  const text = typeof frame.text === "string" ? frame.text.trim() : "";
  if (!profile) return null;
  // Start/end frames only toggle busy state; an empty preview is valid.
  // A finished-turn frame with no text is malformed speech, not a turn-end.
  if (frame.kind === FRAME_KIND && !text) return null;

  const atMs = Number.isFinite(frame.atMs) ? Number(frame.atMs) : nowMs;
  if (nowMs - atMs > MAX_TURN_AGE_MS) return null;

  return {
    kind:
      frame.kind === FRAME_TURN_START_KIND
        ? FRAME_TURN_START_KIND
        : frame.kind === FRAME_TURN_END_KIND
          ? FRAME_TURN_END_KIND
          : FRAME_KIND,
    profile,
    text,
    sessionId: typeof frame.sessionId === "string" ? frame.sessionId : "",
    platform: typeof frame.platform === "string" ? frame.platform : "",
    atMs,
  };
};

/**
 * Subscribe to published turns.
 *
 * `onTurn` is called with `{ kind, profile, text, sessionId, platform, atMs }`;
 * `onTurnStart` (when supplied) is called for `agent.turn.start` frames;
 * `onTurnEnd` (when supplied, else `onTurn`) is called for the terminal
 * `agent.turn.end` frames the plugin sends for empty/failed turns.
 * Returns a handle with `close()`.
 */
function createOfficeSpeechSubscriber(options) {
  const {
    url,
    token,
    channel = DEFAULT_CHANNEL,
    onTurn,
    onTurnStart,
    onTurnEnd,
    hostHeader = "",
    loopbackHostFallback = true,
    log = () => {},
  } = options || {};

  let eventsUrl;
  try {
    eventsUrl = buildEventsUrl(url, token, channel);
  } catch (err) {
    log(`[office-speech] disabled: ${err.message}`);
    return { close() {} };
  }

  let socket = null;
  let closed = false;
  let failures = 0;
  let timer = null;
  let triedLoopbackHost = false;

  const scheduleReconnect = () => {
    if (closed || timer) return;
    const gap = RECONNECT_BACKOFF_MS[Math.min(failures, RECONNECT_BACKOFF_MS.length - 1)];
    failures += 1;
    timer = setTimeout(() => {
      timer = null;
      open(triedLoopbackHost ? LOOPBACK_HOST_HEADER : hostHeader);
    }, gap);
    if (typeof timer.unref === "function") timer.unref();
  };

  function open(host) {
    if (closed) return;
    const wsOptions = {};
    if (host) wsOptions.headers = { Host: host };

    const ws = new WebSocket(eventsUrl, wsOptions);
    socket = ws;

    ws.on("open", () => {
      failures = 0;
      log(`[office-speech] subscribed to ${redactUrl(eventsUrl)}`);
    });

    ws.on("message", (raw) => {
      const asText = Buffer.isBuffer(raw) ? raw.toString() : raw;
      const turn = parseTurnFrame(asText);
      if (!turn) {
        log("[office-speech] frame rejected by parser");
        return;
      }
      try {
        if (turn.kind === FRAME_TURN_START_KIND) {
          onTurnStart?.(turn);
        } else if (turn.kind === FRAME_TURN_END_KIND) {
          (onTurnEnd ?? onTurn)?.(turn);
        } else {
          onTurn?.(turn);
        }
      } catch (err) {
        log(`[office-speech] handler failed: ${err.message}`);
      }
    });

    const retryWithLoopbackHost = (detail) => {
      if (closed || host || triedLoopbackHost || !loopbackHostFallback) return false;
      triedLoopbackHost = true;
      log(
        `[office-speech] backend refused the Host header (${detail}); ` +
          `retrying once with Host: ${LOOPBACK_HOST_HEADER}`,
      );
      try {
        ws.removeAllListeners();
        ws.on("error", () => {});
        ws.terminate();
      } catch {
        // Already gone.
      }
      setImmediate(() => open(LOOPBACK_HOST_HEADER));
      return true;
    };

    ws.on("close", (code) => {
      if (closed) return;
      // A loopback-bound backend refuses a foreign Host with a 4403 close
      // (post-accept guard); retry once the way the JSON-RPC client does.
      if (code === 4403 && retryWithLoopbackHost(`close ${code}`)) return;
      log(`[office-speech] connection closed (${code}); scheduling reconnect`);
      scheduleReconnect();
    });

    // The same Host refusal can also arrive as a plain HTTP rejection of the
    // upgrade itself (pre-accept guard): there the `ws` library surfaces
    // `unexpected-response`, never the 4403 close. Without this handler the
    // failure collapses into an opaque 1006 and the reconnect loop repeats
    // with the same refused Host forever.
    ws.on("unexpected-response", (_req, res) => {
      const status = res?.statusCode;
      log(`[office-speech] upgrade rejected with HTTP ${status}`);
      if ((status === 400 || status === 403) && retryWithLoopbackHost(`HTTP ${status}`)) {
        return;
      }
      scheduleReconnect();
    });

    ws.on("error", (err) => {
      // `close` always follows, which is where reconnects are scheduled; log
      // here so a rejection is never silent.
      log(`[office-speech] socket error: ${err?.message || err}`);
    });
  }

  open(hostHeader);

  return {
    close() {
      closed = true;
      if (timer) clearTimeout(timer);
      timer = null;
      try {
        socket?.close();
      } catch {
        // Already gone.
      }
    },
  };
}

module.exports = {
  DEFAULT_CHANNEL,
  FRAME_KIND,
  FRAME_TURN_START_KIND,
  FRAME_TURN_END_KIND,
  HERMES_AGENT_EVENTS_PATH,
  MAX_TURN_AGE_MS,
  buildEventsUrl,
  createOfficeSpeechSubscriber,
  parseTurnFrame,
};
