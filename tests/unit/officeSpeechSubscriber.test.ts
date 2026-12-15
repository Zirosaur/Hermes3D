import { WebSocketServer } from "ws";
import { describe, expect, it } from "vitest";
import type { AddressInfo } from "node:net";

const { MAX_TURN_AGE_MS, buildEventsUrl, createOfficeSpeechSubscriber, parseTurnFrame } =
  await import("../../server/hermes-agent/office-speech");

const NOW = 1_700_000_000_000;

const frame = (overrides: Record<string, unknown> = {}) =>
  JSON.stringify({
    v: 1,
    kind: "agent.turn",
    profile: "pr-fixer",
    text: "Good morning!",
    sessionId: "20260820_104030_9942e6",
    atMs: NOW,
    ...overrides,
  });

describe("buildEventsUrl", () => {
  it("points a bare origin at the subscriber endpoint", () => {
    const url = new URL(buildEventsUrl("ws://localhost:9119", "secret", "hermes3d"));
    expect(url.pathname).toBe("/api/events");
    expect(url.searchParams.get("channel")).toBe("hermes3d");
    expect(url.searchParams.get("token")).toBe("secret");
  });

  it("upgrades http and https to their WebSocket schemes", () => {
    expect(buildEventsUrl("http://localhost:9119", "t", "c")).toMatch(/^ws:/);
    expect(buildEventsUrl("https://box.ts.net:10000", "t", "c")).toMatch(/^wss:/);
  });

  it("replaces a gateway path rather than appending to it", () => {
    const url = new URL(buildEventsUrl("ws://localhost:9119/api/ws", "t", "c"));
    expect(url.pathname).toBe("/api/events");
  });

  it("omits the token when none is configured", () => {
    const url = new URL(buildEventsUrl("ws://localhost:9119", "", "c"));
    expect(url.searchParams.has("token")).toBe(false);
  });

  it.each([
    ["an empty url", ""],
    ["an unsupported scheme", "ftp://localhost:9119"],
  ])("rejects %s", (_label, input) => {
    expect(() => buildEventsUrl(input, "t", "c")).toThrow();
  });
});

describe("parseTurnFrame", () => {
  it("accepts a well-formed turn", () => {
    expect(parseTurnFrame(frame(), NOW)).toEqual({
      kind: "agent.turn",
      profile: "pr-fixer",
      text: "Good morning!",
      sessionId: "20260820_104030_9942e6",
      platform: "",
      atMs: NOW,
    });
  });

  it("accepts a turn-start frame with no preview text", () => {
    expect(parseTurnFrame(frame({ kind: "agent.turn.start", text: "" }), NOW)).toEqual({
      kind: "agent.turn.start",
      profile: "pr-fixer",
      text: "",
      sessionId: "20260820_104030_9942e6",
      platform: "",
      atMs: NOW,
    });
  });

  it.each([
    ["malformed json", "{not json"],
    ["another publisher's frame", JSON.stringify({ kind: "something.else" })],
    ["a turn with no profile", frame({ profile: "" })],
    ["a turn with no text", frame({ text: "  " })],
  ])("ignores %s", (_label, input) => {
    expect(parseTurnFrame(input, NOW)).toBeNull();
  });

  it("drops a stale turn from a reconnect backlog", () => {
    expect(parseTurnFrame(frame({ atMs: NOW - MAX_TURN_AGE_MS - 1 }), NOW)).toBeNull();
  });

  it("treats a turn with no timestamp as current", () => {
    expect(parseTurnFrame(frame({ atMs: undefined }), NOW)?.atMs).toBe(NOW);
  });
});

describe("createOfficeSpeechSubscriber loopback Host fallback", () => {
  /**
   * Stands in for a loopback-bound hermes-agent behind Tailscale Serve: the
   * forwarded tailnet Host is rejected with a plain HTTP 403 on the upgrade
   * itself (pre-accept guard), never a 4403 close frame, and only a loopback
   * Host is accepted.
   */
  it("retries with a loopback Host when the upgrade is refused with HTTP 403", async () => {
    const hostsSeen: string[] = [];
    const wss = new WebSocketServer({
      port: 0,
      verifyClient: ({ req }, done) => {
        const host = String(req.headers.host ?? "");
        hostsSeen.push(host);
        done(host.split(":")[0].toLowerCase() === "localhost", 403);
      },
    });
    await new Promise<void>((resolve) => wss.on("listening", () => resolve()));
    wss.on("connection", (ws) => {
      ws.send(
        frame({ profile: "coder", text: "Fallback working", atMs: Date.now() }),
      );
    });
    const { port } = wss.address() as AddressInfo;

    const logs: string[] = [];
    const turnReceived = new Promise<Record<string, unknown>>((resolve, reject) => {
      setTimeout(() => reject(new Error("never received a turn")), 5000);
      const sub = createOfficeSpeechSubscriber({
        url: `ws://127.0.0.1:${port}`,
        token: "t",
        onTurn: (turn: Record<string, unknown>) => resolve(turn),
        log: (line: string) => logs.push(line),
      });
      void sub;
    });

    try {
      const turn = await turnReceived;
      expect(turn.profile).toBe("coder");
      expect(turn.text).toBe("Fallback working");
      expect(hostsSeen[0]).toMatch(/^127\.0\.0\.1/);
      expect(hostsSeen[1]).toBe("localhost");
      expect(logs.some((l) => l.includes("upgrade rejected with HTTP 403"))).toBe(true);
      expect(logs.some((l) => l.includes("retrying once with Host: localhost"))).toBe(true);
    } finally {
      wss.clients.forEach((c) => c.terminate());
      await new Promise<void>((resolve) => wss.close(() => resolve()));
    }
  });

  it("accepts an empty terminal turn-end frame and rejects empty speech", () => {
    expect(
      parseTurnFrame(frame({ kind: "agent.turn.end", text: "", profile: "coder" }), NOW),
    ).toEqual({
      kind: "agent.turn.end",
      profile: "coder",
      text: "",
      sessionId: "20260820_104030_9942e6",
      platform: "",
      atMs: NOW,
    });
    // A finished-turn frame with no text is malformed speech, not a turn-end.
    expect(parseTurnFrame(frame({ kind: "agent.turn", text: "   " }), NOW)).toBeNull();
  });
});
