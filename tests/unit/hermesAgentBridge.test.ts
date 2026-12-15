// @vitest-environment node
import { afterEach, describe, expect, it } from "vitest";
import { WebSocketServer, type WebSocket as WsSocket } from "ws";
import type { AddressInfo } from "node:net";

const { buildJsonRpcUrl, redactUrl } = await import("../../server/hermes-agent/jsonrpc-client");
const { createHermesAgentUpstream, toHermes3dMessages } = await import(
  "../../server/hermes-agent/bridge"
);

type Frame = Record<string, unknown>;
type RpcHandler = (params: Frame, emit: (type: string, payload: Frame) => void) => Frame | void;

/** Read a dotted path out of a decoded frame without widening everything to `any`. */
const at = (source: unknown, path: string): unknown =>
  path
    .split(".")
    .reduce<unknown>((acc, key) => (acc as Record<string, unknown> | undefined)?.[key], source);

const servers: WebSocketServer[] = [];
const upstreams: { terminate: () => void }[] = [];

afterEach(async () => {
  for (const upstream of upstreams.splice(0)) {
    try {
      upstream.terminate();
    } catch {}
  }
  for (const server of servers.splice(0)) {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
});

/**
 * Minimal stand-in for hermes-agent's /api/ws: emits gateway.ready on connect,
 * answers JSON-RPC requests from `handlers`, and lets a handler push events.
 */
const startFakeHermesAgent = async (handlers: Record<string, RpcHandler>) => {
  const wss = new WebSocketServer({ port: 0 });
  servers.push(wss);
  await new Promise<void>((resolve) => wss.on("listening", () => resolve()));

  const received: Frame[] = [];

  wss.on("connection", (ws: WsSocket, req) => {
    const url = new URL(req.url ?? "/", "http://localhost");
    received.push({ __connect: true, path: url.pathname, token: url.searchParams.get("token") });

    const send = (obj: unknown) => ws.send(JSON.stringify(obj));
    const emit = (type: string, payload: Frame) =>
      send({ jsonrpc: "2.0", method: "event", params: { type, session_id: "s1", payload } });

    send({ jsonrpc: "2.0", method: "event", params: { type: "gateway.ready", payload: {} } });

    ws.on("message", (raw) => {
      const request = JSON.parse(String(raw)) as Frame;
      received.push(request);
      const handler = handlers[String(request.method)];
      if (!handler) {
        send({
          jsonrpc: "2.0",
          id: request.id,
          error: { code: -32601, message: "unknown method" },
        });
        return;
      }
      const result = handler((request.params ?? {}) as Frame, emit);
      send({ jsonrpc: "2.0", id: request.id, result: result ?? {} });
    });
  });

  const { port } = wss.address() as AddressInfo;
  return { url: `ws://127.0.0.1:${port}`, received };
};

/** Drive the bridge and collect the frames it sends back toward the browser.
 * `rosterProfiles` injects the REST /api/profiles rows through the bridge's
 * test seam; omit it to exercise the fallback roster. `restOverride` fields
 * the dashboard REST surfaces (config/files/cron/skills/usage) the same way. */
type RestCall = { method: string; path: string; body?: unknown };
const openBridge = async (
  url: string,
  token = "",
  rosterProfiles?: unknown[],
  restOverride?: (call: RestCall) => Promise<unknown>,
) => {
  const frames: Frame[] = [];
  const upstream = createHermesAgentUpstream({
    url,
    token,
    rosterProfiles: rosterProfiles ?? null,
    restOverride: restOverride ?? null,
  });
  upstreams.push(upstream);
  upstream.on("message", (raw: string) => frames.push(JSON.parse(raw) as Frame));

  await new Promise<void>((resolve, reject) => {
    upstream.on("open", () => resolve());
    upstream.on("error", reject);
    setTimeout(() => reject(new Error("bridge did not open")), 5000);
  });

  const send = (frame: Frame) => upstream.send(JSON.stringify(frame));

  const waitFor = async (predicate: (frame: Frame) => boolean, label: string) => {
    const start = Date.now();
    while (Date.now() - start < 5000) {
      const hit = frames.find(predicate);
      if (hit) return hit;
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    throw new Error(`timed out waiting for ${label}; saw ${JSON.stringify(frames)}`);
  };

  return { upstream, frames, send, waitFor };
};

describe("buildJsonRpcUrl", () => {
  it("appends the gateway path and maps https to wss", () => {
    expect(buildJsonRpcUrl("https://host.ts.net:8443", "abc")).toBe(
      "wss://host.ts.net:8443/api/ws?token=abc",
    );
  });

  it("keeps a path the caller already supplied", () => {
    expect(buildJsonRpcUrl("wss://host.ts.net:8443/api/ws", "")).toBe(
      "wss://host.ts.net:8443/api/ws",
    );
  });

  it("maps http to ws and tolerates a trailing slash", () => {
    expect(buildJsonRpcUrl("http://localhost:9119/", "t")).toBe(
      "ws://localhost:9119/api/ws?token=t",
    );
  });

  it("rejects a scheme that is not http(s) or ws(s)", () => {
    expect(() => buildJsonRpcUrl("ftp://host", "")).toThrow(/Unsupported scheme/);
  });

  it("keeps the token out of logged URLs", () => {
    expect(redactUrl("wss://h/api/ws?token=secret")).toBe("wss://h/api/ws?token=***");
  });
});

describe("loopback Host fallback", () => {
  /**
   * Stands in for a loopback-bound hermes-agent behind Tailscale Serve, which
   * forwards the client's Host verbatim: the tailnet name is refused with 4403
   * and only a loopback Host gets through.
   */
  const startHostStrictAgent = async () => {
    const wss = new WebSocketServer({ port: 0 });
    servers.push(wss);
    await new Promise<void>((resolve) => wss.on("listening", () => resolve()));

    const hostsSeen: string[] = [];
    wss.on("connection", (ws: WsSocket, req) => {
      const host = String(req.headers.host ?? "");
      hostsSeen.push(host);
      const hostOnly = host.split(":")[0].toLowerCase();
      if (!["localhost", "127.0.0.1", "::1"].includes(hostOnly)) {
        ws.close(4403, "host_mismatch");
        return;
      }
      ws.send(JSON.stringify({ jsonrpc: "2.0", method: "event", params: { type: "gateway.ready", payload: {} } }));
    });

    const { port } = wss.address() as AddressInfo;
    return { port, hostsSeen };
  };

  it("retries with a loopback Host when the backend refuses the forwarded one", async () => {
    const { port, hostsSeen } = await startHostStrictAgent();
    const { HermesAgentJsonRpcClient } = await import("../../server/hermes-agent/jsonrpc-client");

    // 127.0.0.1 resolves, but the Host header carries a name the backend rejects.
    const client = new HermesAgentJsonRpcClient({ url: `ws://127.0.0.1:${port}`, token: "t" });
    client.hostHeader = "box.ts.net";
    client.loopbackHostFallback = true;

    const ready = new Promise<void>((resolve, reject) => {
      client.on("ready", () => resolve());
      client.on("close", (code: number) => reject(new Error(`closed ${code}`)));
      setTimeout(() => reject(new Error("never became ready")), 5000);
    });
    client.connect();
    await ready;

    expect(hostsSeen[0]).toBe("box.ts.net");
    expect(hostsSeen[1]).toBe("localhost");
    expect(client.usedLoopbackHost).toBe(true);
    client.terminate();
  });

  it("retries when the upgrade is refused with HTTP 403 before accepting", async () => {
    // How a loopback-bound hermes-agent actually refuses a foreign Host on
    // /api/ws: the handshake is rejected outright rather than accepted-then-closed.
    const hostsSeen: string[] = [];
    const wss = new WebSocketServer({
      port: 0,
      verifyClient: ({ req }, done) => {
        const host = String(req.headers.host ?? "");
        hostsSeen.push(host);
        done(host.split(":")[0].toLowerCase() === "localhost", 403);
      },
    });
    servers.push(wss);
    await new Promise<void>((resolve) => wss.on("listening", () => resolve()));
    wss.on("connection", (ws: WsSocket) => {
      ws.send(JSON.stringify({ jsonrpc: "2.0", method: "event", params: { type: "gateway.ready", payload: {} } }));
    });
    const { port } = wss.address() as AddressInfo;

    const { HermesAgentJsonRpcClient } = await import("../../server/hermes-agent/jsonrpc-client");
    const client = new HermesAgentJsonRpcClient({ url: `ws://127.0.0.1:${port}`, token: "t" });
    client.hostHeader = "box.ts.net";

    const ready = new Promise<void>((resolve, reject) => {
      client.on("ready", () => resolve());
      client.on("error", (e: Error) => reject(e));
      setTimeout(() => reject(new Error("never became ready")), 5000);
    });
    client.connect();
    await ready;

    expect(hostsSeen[0]).toBe("box.ts.net");
    expect(hostsSeen[1]).toBe("localhost");
    client.terminate();
  });

  it("gives up after one retry rather than looping", async () => {
    const wss = new WebSocketServer({ port: 0 });
    servers.push(wss);
    await new Promise<void>((resolve) => wss.on("listening", () => resolve()));
    let attempts = 0;
    wss.on("connection", (ws: WsSocket) => {
      attempts += 1;
      ws.close(4403, "host_mismatch");
    });
    const { port } = wss.address() as AddressInfo;

    const { HermesAgentJsonRpcClient } = await import("../../server/hermes-agent/jsonrpc-client");
    const client = new HermesAgentJsonRpcClient({ url: `ws://127.0.0.1:${port}`, token: "t" });

    const closed = new Promise<number>((resolve) => client.on("close", (code: number) => resolve(code)));
    client.connect();
    expect(await closed).toBe(4403);
    expect(attempts).toBe(2);
  });
});

describe("profiles as agents", () => {
  // Verbatim rows from a live hermes-agent `profiles.list`.
  const backendProfiles = [
    {
      name: "default",
      path: "/Users/lukeai1/.hermes",
      is_default: true,
      model: "claude-haiku-4-5-20251001",
      description: "",
      display_name: "",
    },
    {
      name: "allan",
      path: "/Users/lukeai1/.hermes/profiles/allan",
      is_default: false,
      model: "claude-haiku-4-5-20251001",
      description:
        "Allan — technical planner and business systems analyst for Smartways. Converts Jira tickets into plans.",
      display_name: "",
    },
    {
      name: "andrew",
      path: "/Users/lukeai1/.hermes/profiles/andrew",
      is_default: false,
      model: "claude-opus-4-8",
      description: "Andrew — senior full-stack software developer for Smartways.",
      display_name: "",
    },
  ];

  it("keeps every profile as its own agent unless the backend marks an alias", async () => {
    const { toHermes3dAgents } = await import("../../server/hermes-agent/bridge");
    const agents = toHermes3dAgents(backendProfiles);
    // Same live model is not identity: the launch profile and allan have
    // separate state stores, so sharing a model must not fold desks.
    expect(agents.map((a) => a.id)).toEqual(["default", "allan", "andrew"]);
    expect(agents.map((a) => a.name)).toEqual(["Default", "Allan", "Andrew"]);
    expect(agents.find((a) => a.id === "allan")?.aliasProfile).toBe("");
  });

  it("folds the launch profile only on an explicit alias marker", async () => {
    const { toHermes3dAgents, resolveDefaultAgentId } = await import("../../server/hermes-agent/bridge");
    const aliased = backendProfiles.map((row) =>
      row.name === "allan" ? { ...row, alias_of: "default" } : row,
    );
    const agents = toHermes3dAgents(aliased);
    const alias = agents.find((a) => a.id === "allan");
    expect(agents.map((a) => a.id)).toEqual(["allan", "andrew"]);
    expect(alias?.isDefault).toBe(true);
    expect(alias?.aliasProfile).toBe("default");
    expect(resolveDefaultAgentId(agents)).toBe("allan");
  });

  it("routes non-default agents by profile and leaves the default unnamed", async () => {
    const { toHermes3dAgents } = await import("../../server/hermes-agent/bridge");
    const [def, allan] = toHermes3dAgents(backendProfiles);
    // An empty profile means "launch profile" upstream; naming it is wrong.
    expect(def.profile).toBe("");
    expect(allan.profile).toBe("allan");
  });

  it("uses the description after the dash as the role", async () => {
    const { toHermes3dAgents } = await import("../../server/hermes-agent/bridge");
    const allan = toHermes3dAgents(backendProfiles).find((a) => a.id === "allan");
    expect(allan?.role.startsWith("technical planner")).toBe(true);
  });

  it("picks the flagged profile as the default agent", async () => {
    const { toHermes3dAgents, resolveDefaultAgentId } = await import(
      "../../server/hermes-agent/bridge"
    );
    const distinctProfiles = backendProfiles.map((row, index) => ({ ...row, model: `model-${index}` }));
    expect(resolveDefaultAgentId(toHermes3dAgents(distinctProfiles))).toBe("default");
  });

  it("ignores unusable rows", async () => {
    const { toHermes3dAgents } = await import("../../server/hermes-agent/bridge");
    expect(toHermes3dAgents([null, {}, "x", { name: "" }])).toEqual([]);
    expect(toHermes3dAgents(undefined)).toEqual([]);
  });

  it("advertises every profile and creates sessions against the right one", async () => {
    const createCalls: Frame[] = [];
    // Distinct models: no alias folding, so `default` stays its own desk and
    // profile routing is observable for every agent segment.
    const routedProfiles = backendProfiles.map((row, index) => ({
      ...row,
      model: `model-${index}`,
    }));
    const agent = await startFakeHermesAgent({
      "profiles.list": () => ({ profiles: routedProfiles }),
      "session.create": (params) => {
        createCalls.push(params);
        return { session_id: `rt-${createCalls.length}` };
      },
      "prompt.submit": () => ({}),
    });
    const bridge = await openBridge(agent.url, "", routedProfiles);

    bridge.send({ type: "req", id: "c1", method: "connect", params: {} });
    await bridge.waitFor((f) => f.type === "res" && f.id === "c1", "hello-ok");

    bridge.send({ type: "req", id: "a1", method: "agents.list", params: {} });
    const listed = await bridge.waitFor((f) => f.type === "res" && f.id === "a1", "agents.list");
    expect((at(listed, "payload.agents") as unknown[]).length).toBeGreaterThan(0);

    // A prompt aimed at Allan's desk must run under Allan's profile.
    bridge.send({
      type: "req",
      id: "s1",
      method: "chat.send",
      params: { sessionKey: "agent:allan:main", message: "hi" },
    });
    await bridge.waitFor((f) => f.type === "res" && f.id === "s1", "chat.send");
    expect(createCalls.at(-1)).toEqual({ profile: "allan" });

    // The default agent must NOT send a profile — that means "launch profile".
    bridge.send({
      type: "req",
      id: "s2",
      method: "chat.send",
      params: { sessionKey: "agent:default:main", message: "hi" },
    });
    await bridge.waitFor((f) => f.type === "res" && f.id === "s2", "chat.send default");
    expect(createCalls.at(-1)).toEqual({});
  });

  it("loads chat transcript via session.resume with the roster profile", async () => {
    const resumeCalls: Frame[] = [];
    const agent = await startFakeHermesAgent({
      "profiles.list": () => ({ profiles: backendProfiles }),
      "session.create": () => ({
        session_id: "rt-allan-1",
        stored_session_id: "20260409_allanstored",
        message_count: 0,
        messages: [],
      }),
      "session.resume": (params) => {
        resumeCalls.push(params);
        return {
          session_id: "rt-allan-resumed",
          session_key: "20260409_allanstored",
          stored_session_id: "20260409_allanstored",
          message_count: 2,
          messages: [
            { role: "user", text: "hi from allan desk" },
            { role: "assistant", text: "hello from allan" },
          ],
        };
      },
      "prompt.submit": () => ({}),
    });
    const bridge = await openBridge(agent.url, "", backendProfiles);

    bridge.send({ type: "req", id: "c1", method: "connect", params: {} });
    await bridge.waitFor((f) => f.type === "res" && f.id === "c1", "hello-ok");

    // chat.send creates + remembers the stored id for allan's main key.
    bridge.send({
      type: "req",
      id: "s1",
      method: "chat.send",
      params: { sessionKey: "agent:allan:main", message: "hi from allan desk" },
    });
    await bridge.waitFor((f) => f.type === "res" && f.id === "s1", "chat.send");

    // chat.history must resume the stored session (not session.history on the
    // runtime id) and must carry the roster-derived profile.
    bridge.send({
      type: "req",
      id: "h1",
      method: "chat.history",
      params: { sessionKey: "agent:allan:main" },
    });
    const hist = await bridge.waitFor((f) => f.type === "res" && f.id === "h1", "chat.history");
    const messages = at(hist, "payload.messages") as { role: string; content?: string }[];
    expect(messages).toHaveLength(2);
    expect(messages[0].role).toBe("user");
    expect(messages[0].content).toBe("hi from allan desk");
    expect(messages[1].role).toBe("assistant");
    expect(messages[1].content).toBe("hello from allan");

    expect(resumeCalls.at(-1)).toMatchObject({
      session_id: "20260409_allanstored",
      omit_messages: false,
    });
    // The roster is injected via the bridge test seam (the plain-ws harness
    // cannot serve the https /api/profiles endpoint), so the resume must
    // carry allan's profile — the launch namespace would answer not found.
    expect(resumeCalls.at(-1)).toMatchObject({ profile: "allan" });
  });

  it("falls back to a single agent when the backend has no profiles.list", async () => {
    const agent = await startFakeHermesAgent({});
    const bridge = await openBridge(agent.url);
    bridge.send({ type: "req", id: "c1", method: "connect", params: {} });
    const res = await bridge.waitFor((f) => f.type === "res" && f.id === "c1", "hello-ok");
    expect((at(res, "payload.snapshot.health.agents") as unknown[]).length).toBe(1);
    expect(at(res, "payload.snapshot.health.defaultAgentId")).toBe("hermes");
  });
});

describe("toHermes3dCronJobs", () => {
  // Verbatim row shape returned by a live hermes-agent `cron.manage` list.
  const agentJob = {
    job_id: "f43da87997a8",
    name: "Daily token spend - morning briefing",
    prompt_preview: "Run `hermes insights --days 1` and extract today's data.",
    schedule: "0 7 * * *",
    repeat: "forever",
    deliver: "origin",
    next_run_at: "2026-08-19T07:00:00-05:00",
    last_run_at: "2026-08-18T07:00:40.472539-05:00",
    last_status: "ok",
    last_delivery_error: null,
    last_fire_error: null,
    enabled: true,
    state: "scheduled",
  };

  it("fills in the fields the office task board reads unguarded", async () => {
    const { toHermes3dCronJobs } = await import("../../server/hermes-agent/bridge");
    const [job] = toHermes3dCronJobs([agentJob]);

    // These four are exactly what crashed the office page when forwarded raw.
    expect(job.id).toBe("f43da87997a8");
    expect(job.payload).toEqual({ kind: "agentTurn", message: agentJob.prompt_preview });
    expect(job.schedule).toEqual({ kind: "cron", expr: "0 7 * * *" });
    expect(typeof job.state).toBe("object");
    expect(job.state.lastStatus).toBe("ok");
    expect(job.state.nextRunAtMs).toBe(Date.parse(agentJob.next_run_at));
    expect(Number.isFinite(job.updatedAtMs)).toBe(true);
  });

  it("marks a running job so the board can show it as working", async () => {
    const { toHermes3dCronJobs } = await import("../../server/hermes-agent/bridge");
    const [job] = toHermes3dCronJobs([{ ...agentJob, state: "running" }]);
    expect(typeof job.state.runningAtMs).toBe("number");
  });

  it("surfaces a failure so the board can flag it", async () => {
    const { toHermes3dCronJobs } = await import("../../server/hermes-agent/bridge");
    const [job] = toHermes3dCronJobs([
      { ...agentJob, last_status: "error", last_fire_error: "boom" },
    ]);
    expect(job.state.lastStatus).toBe("error");
    expect(job.state.lastError).toBe("boom");
  });

  it("drops rows with no id and tolerates junk", async () => {
    const { toHermes3dCronJobs } = await import("../../server/hermes-agent/bridge");
    expect(toHermes3dCronJobs([{}, null, "nope", { name: "no id" }])).toEqual([]);
    expect(toHermes3dCronJobs(undefined)).toEqual([]);
  });

  it("reads the other schedule spellings hermes-agent emits", async () => {
    const { toHermes3dSchedule } = await import("../../server/hermes-agent/bridge");
    expect(toHermes3dSchedule("30m")).toEqual({ kind: "every", everyMs: 1_800_000 });
    expect(toHermes3dSchedule("every 2h")).toEqual({ kind: "every", everyMs: 7_200_000 });
    expect(toHermes3dSchedule("0 9 * * *")).toEqual({ kind: "cron", expr: "0 9 * * *" });
    expect(toHermes3dSchedule("2026-06-01T09:00:00Z")).toEqual({
      kind: "at",
      at: "2026-06-01T09:00:00Z",
    });
  });
});

describe("toHermes3dMessages", () => {
  it("renames text to content and drops non-conversational rows", () => {
    expect(
      toHermes3dMessages([
        { role: "user", text: "hi" },
        { role: "tool", name: "terminal" },
        { role: "assistant", text: "hello" },
      ]),
    ).toEqual([
      { role: "user", content: "hi" },
      { role: "assistant", content: "hello" },
    ]);
  });

  it("returns an empty list for a missing transcript", () => {
    expect(toHermes3dMessages(undefined)).toEqual([]);
  });
});

describe("hermes-agent bridge", () => {
  it("sends the token as a query param on /api/ws", async () => {
    const agent = await startFakeHermesAgent({});
    await openBridge(agent.url, "tok-123");

    expect(agent.received.find((frame) => frame.__connect)).toMatchObject({
      path: "/api/ws",
      token: "tok-123",
    });
  });

  it("answers connect with a hello-ok advertising one agent", async () => {
    const agent = await startFakeHermesAgent({});
    const bridge = await openBridge(agent.url);

    bridge.send({ type: "req", id: "c1", method: "connect", params: {} });
    const res = await bridge.waitFor((f) => f.type === "res" && f.id === "c1", "hello-ok");

    expect(res.ok).toBe(true);
    expect(at(res, "payload.type")).toBe("hello-ok");
    expect(at(res, "payload.snapshot.health.agents")).toHaveLength(1);
    expect(at(res, "payload.snapshot.health.defaultAgentId")).toBe("hermes");
  });

  it("turns chat.send into prompt.submit and streams deltas into chat events", async () => {
    const agent = await startFakeHermesAgent({
      "session.create": () => ({ session_id: "s1", stored_session_id: "stored-1" }),
      "prompt.submit": (_params, emit) => {
        setTimeout(() => {
          emit("message.start", {});
          emit("message.delta", { text: "Hel" });
          emit("message.delta", { text: "lo" });
          emit("message.complete", { text: "Hello", status: "complete" });
        }, 10);
        return { status: "streaming" };
      },
    });
    const bridge = await openBridge(agent.url);

    bridge.send({
      type: "req",
      id: "m1",
      method: "chat.send",
      params: { sessionKey: "agent:hermes:main", message: "hi", idempotencyKey: "run-1" },
    });

    const started = await bridge.waitFor((f) => f.type === "res" && f.id === "m1", "chat.send res");
    expect(started.payload).toMatchObject({ status: "started", runId: "run-1" });

    const submitted = agent.received.find((frame) => frame.method === "prompt.submit");
    expect(submitted?.params).toMatchObject({ session_id: "s1", text: "hi" });

    const final = await bridge.waitFor(
      (f) => f.event === "chat" && at(f, "payload.state") === "final",
      "final chat event",
    );
    expect(at(final, "payload.message")).toEqual({ role: "assistant", content: "Hello" });
    expect(at(final, "payload.runId")).toBe("run-1");

    // Deltas accumulate, so the browser always receives the full text so far.
    const deltas = bridge.frames.filter(
      (f) => f.event === "chat" && at(f, "payload.state") === "delta",
    );
    expect(deltas.map((frame) => at(frame, "payload.message.content"))).toEqual(["Hel", "Hello"]);
  });

  it("reports a failed prompt as an error response rather than a silent hang", async () => {
    const agent = await startFakeHermesAgent({
      "session.create": () => ({ session_id: "s1" }),
    });
    const bridge = await openBridge(agent.url);

    bridge.send({
      type: "req",
      id: "m2",
      method: "chat.send",
      params: { sessionKey: "agent:hermes:main", message: "hi" },
    });

    const res = await bridge.waitFor((f) => f.type === "res" && f.id === "m2", "chat.send failure");
    expect(res.ok).toBe(false);
    expect(at(res, "error.code")).toBe("hermes_agent.prompt_failed");
  });

  it("maps chat.abort onto session.interrupt", async () => {
    const agent = await startFakeHermesAgent({
      "session.create": () => ({ session_id: "s1" }),
      "prompt.submit": () => ({ status: "streaming" }),
      "session.interrupt": () => ({ status: "interrupted" }),
    });
    const bridge = await openBridge(agent.url);

    bridge.send({
      type: "req",
      id: "m3",
      method: "chat.send",
      params: { sessionKey: "agent:hermes:main", message: "hi", idempotencyKey: "run-9" },
    });
    await bridge.waitFor((f) => f.type === "res" && f.id === "m3", "chat.send res");

    bridge.send({ type: "req", id: "a1", method: "chat.abort", params: { runId: "run-9" } });
    const res = await bridge.waitFor((f) => f.type === "res" && f.id === "a1", "abort res");

    expect(res.payload).toMatchObject({ ok: true, aborted: 1 });
    expect(agent.received.some((frame) => frame.method === "session.interrupt")).toBe(true);
  });

  it("surfaces stored hermes-agent sessions alongside the main key", async () => {
    const agent = await startFakeHermesAgent({
      "session.list": () => ({
        sessions: [{ id: "20260409_abc", title: "Yesterday's chat", started_at: 1000 }],
      }),
    });
    const bridge = await openBridge(agent.url);

    bridge.send({ type: "req", id: "s1", method: "sessions.list", params: {} });
    const res = await bridge.waitFor((f) => f.type === "res" && f.id === "s1", "sessions.list");

    const sessions = at(res, "payload.sessions") as { key: string }[];
    expect(sessions.map((session) => session.key)).toEqual(
      expect.arrayContaining(["agent:hermes:main", "agent:hermes:20260409_abc"]),
    );
  });

  it("returns provider-tagged choices from model.options providers", async () => {
    const agent = await startFakeHermesAgent({
      "model.options": () => ({
        model: "architect",
        provider: "custom:9router",
        providers: [
          { slug: "9router", is_current: true, models: ["architect", "coder"] },
          { slug: "openrouter", models: ["architect", "gpt-5"] },
        ],
      }),
    });
    const bridge = await openBridge(agent.url);

    bridge.send({ type: "req", id: "k2", method: "models.list", params: {} });
    const res = await bridge.waitFor((f) => f.type === "res" && f.id === "k2", "models.list");

    const models = at(res, "payload.models") as { id: string; provider: string }[];
    // The is_current provider uses its full id; same model id under another
    // provider is a distinct choice, never collapsed by id alone.
    expect(models).toEqual(
      expect.arrayContaining([
        { id: "architect", name: "architect", provider: "custom:9router" },
        { id: "coder", name: "coder", provider: "custom:9router" },
        { id: "architect", name: "architect", provider: "openrouter" },
        { id: "gpt-5", name: "gpt-5", provider: "openrouter" },
      ]),
    );
    expect(models.every((m) => typeof m.provider === "string" && m.provider.length > 0)).toBe(true);
  });

  it("keeps working when an optional upstream method is unavailable", async () => {
    const agent = await startFakeHermesAgent({});
    const bridge = await openBridge(agent.url);

    bridge.send({ type: "req", id: "k1", method: "models.list", params: {} });
    const res = await bridge.waitFor((f) => f.type === "res" && f.id === "k1", "models.list");

    expect(res.ok).toBe(true);
    // Data-driven contract: no roster model and no upstream options means an
    // explicit empty list, never an invented "hermes" model.
    expect(at(res, "payload.models")).toEqual([]);
  });
});

describe("REST-backed methods via restOverride seam", () => {
  const roster = [
    {
      name: "default",
      path: "/home/hermes/.hermes",
      is_default: true,
      model: "architect",
      provider: "custom:9router",
      description: "",
      display_name: "",
    },
    {
      name: "coder",
      path: "/home/hermes/.hermes/profiles/coder",
      is_default: false,
      model: "coder",
      provider: "custom:9router",
      description: "Coder — writes code",
      display_name: "",
    },
  ];
  const httpError = (statusCode: number, message: string) =>
    Object.assign(new Error(message), { statusCode });

  it("config.get reads real config + raw path; patch enforces baseHash", async () => {
    const { configHashOf } = await import("../../server/hermes-agent/bridge");
    const stored = {
      gateway: { reload: { mode: "hybrid" } },
      approvals: { mode: "smart" },
      custom: { keep: 1 },
    };
    const puts: Frame[] = [];
    const agent = await startFakeHermesAgent({});
    const bridge = await openBridge(agent.url, "", roster, async (call: RestCall) => {
      if (call.method === "GET" && call.path.startsWith("/api/config/raw")) {
        return { yaml: "gateway: {}", path: "/home/hermes/.hermes/config.yaml" };
      }
      if (call.method === "GET" && call.path.startsWith("/api/config")) return stored;
      if (call.method === "PUT" && call.path.startsWith("/api/config")) {
        puts.push(call.body as Frame);
        return { ok: true };
      }
      throw new Error(`unexpected REST ${call.method} ${call.path}`);
    });

    bridge.send({ type: "req", id: "c1", method: "connect", params: {} });
    await bridge.waitFor((f) => f.type === "res" && f.id === "c1", "hello-ok");

    bridge.send({ type: "req", id: "g1", method: "config.get", params: {} });
    const got = await bridge.waitFor((f) => f.type === "res" && f.id === "g1", "config.get");
    expect(at(got, "payload.config.gateway.reload.mode")).toBe("hybrid");
    expect(at(got, "payload.path")).toBe("/home/hermes/.hermes/config.yaml");
    expect(at(got, "payload.hash")).toBe(configHashOf(stored));

    // Stale baseHash must be refused, never forced through.
    bridge.send({
      type: "req",
      id: "p1",
      method: "config.patch",
      params: { raw: JSON.stringify({ gateway: { reload: { mode: "hot" } } }), baseHash: "stale" },
    });
    const stale = await bridge.waitFor((f) => f.type === "res" && f.id === "p1", "config.patch stale");
    expect(stale.ok).toBe(false);
    expect(String(at(stale, "error.message"))).toMatch(/re-run config\.get/);
    expect(puts).toHaveLength(0);

    bridge.send({
      type: "req",
      id: "p2",
      method: "config.patch",
      params: {
        raw: JSON.stringify({ gateway: { reload: { mode: "hot" } } }),
        baseHash: configHashOf(stored),
      },
    });
    const patched = await bridge.waitFor((f) => f.type === "res" && f.id === "p2", "config.patch ok");
    expect(patched.ok).toBe(true);
    // Deep-merge: untouched keys survive the write.
    const writtenConfig = (puts[0].config ?? {}) as {
      gateway?: { reload?: { mode?: string } };
      approvals?: { mode?: string };
      custom?: { keep?: number };
    };
    expect(writtenConfig.gateway?.reload?.mode).toBe("hot");
    expect(writtenConfig.approvals?.mode).toBe("smart");
    expect(writtenConfig.custom?.keep).toBe(1);
  });

  it("agents.files round-trips through fs endpoints and rejects junk names", async () => {
    const writes: Frame[] = [];
    const agent = await startFakeHermesAgent({});
    const bridge = await openBridge(agent.url, "", roster, async (call: RestCall) => {
      if (call.method === "GET" && call.path.includes("/api/fs/read-text")) {
        if (call.path.includes("MEMORY.md")) throw httpError(404, "File not found");
        return { text: "# Coder soul\n", path: "/x" };
      }
      if (call.method === "POST" && call.path === "/api/fs/write-text") {
        writes.push(call.body as Frame);
        return { ok: true };
      }
      throw new Error(`unexpected REST ${call.method} ${call.path}`);
    });

    bridge.send({ type: "req", id: "c1", method: "connect", params: {} });
    await bridge.waitFor((f) => f.type === "res" && f.id === "c1", "hello-ok");

    bridge.send({
      type: "req",
      id: "f1",
      method: "agents.files.get",
      params: { agentId: "coder", name: "SOUL.md" },
    });
    const soul = await bridge.waitFor((f) => f.type === "res" && f.id === "f1", "files.get soul");
    expect(at(soul, "payload.file.missing")).toBe(false);
    expect(at(soul, "payload.file.content")).toBe("# Coder soul\n");
    expect(at(soul, "payload.file.path")).toBe("/home/hermes/.hermes/profiles/coder/SOUL.md");

    bridge.send({
      type: "req",
      id: "f2",
      method: "agents.files.get",
      params: { agentId: "coder", name: "MEMORY.md" },
    });
    const mem = await bridge.waitFor((f) => f.type === "res" && f.id === "f2", "files.get memory");
    expect(at(mem, "payload.file.missing")).toBe(true);

    bridge.send({
      type: "req",
      id: "f3",
      method: "agents.files.set",
      params: { agentId: "coder", name: "SOUL.md", content: "new soul" },
    });
    const set = await bridge.waitFor((f) => f.type === "res" && f.id === "f3", "files.set");
    expect(set.ok).toBe(true);
    expect(writes[0]).toEqual({
      path: "/home/hermes/.hermes/profiles/coder/SOUL.md",
      content: "new soul",
    });

    bridge.send({
      type: "req",
      id: "f4",
      method: "agents.files.get",
      params: { agentId: "coder", name: "../config.yaml" },
    });
    const junk = await bridge.waitFor((f) => f.type === "res" && f.id === "f4", "files.get junk");
    expect(junk.ok).toBe(false);
  });

  it("cron.add maps the UI shape and refuses systemEvent payloads", async () => {
    const posts: Frame[] = [];
    const agent = await startFakeHermesAgent({});
    const bridge = await openBridge(agent.url, "", roster, async (call: RestCall) => {
      if (call.method === "POST" && call.path.startsWith("/api/cron/jobs")) {
        posts.push(call.body as Frame);
        return {
          id: "job-1",
          name: "Morning brief",
          prompt: "Summarize the inbox",
          schedule: "every 30m",
          enabled: true,
          state: "scheduled",
        };
      }
      throw new Error(`unexpected REST ${call.method} ${call.path}`);
    });

    bridge.send({ type: "req", id: "c1", method: "connect", params: {} });
    await bridge.waitFor((f) => f.type === "res" && f.id === "c1", "hello-ok");

    bridge.send({
      type: "req",
      id: "a1",
      method: "cron.add",
      params: {
        name: "Morning brief",
        agentId: "coder",
        enabled: true,
        schedule: { kind: "every", everyMs: 30 * 60_000 },
        sessionTarget: "isolated",
        wakeMode: "now",
        payload: { kind: "agentTurn", message: "Summarize the inbox" },
      },
    });
    const added = await bridge.waitFor((f) => f.type === "res" && f.id === "a1", "cron.add");
    expect(added.ok).toBe(true);
    expect(posts[0].prompt).toBe("Summarize the inbox");
    expect(posts[0].schedule).toBe("every 30m");
    expect(at(added, "payload.id")).toBe("job-1");
    expect(at(added, "payload.schedule")).toEqual({ kind: "every", everyMs: 30 * 60_000 });

    bridge.send({
      type: "req",
      id: "a2",
      method: "cron.add",
      params: {
        name: "Main ping",
        agentId: "coder",
        schedule: { kind: "cron", expr: "0 9 * * *" },
        sessionTarget: "main",
        wakeMode: "now",
        payload: { kind: "systemEvent", text: "ping" },
      },
    });
    const refused = await bridge.waitFor((f) => f.type === "res" && f.id === "a2", "cron.add systemEvent");
    expect(refused.ok).toBe(false);
    expect(posts).toHaveLength(1);
  });

  it("approval routing is pinned to the requesting session, unknown ids error", async () => {
    const respondCalls: Frame[] = [];
    const agent = await startFakeHermesAgent({
      "session.create": () => ({ session_id: "rt-1" }),
      "prompt.submit": () => ({}),
      "approval.respond": (params) => {
        respondCalls.push(params);
        return { resolved: 1 };
      },
    });
    const bridge = await openBridge(agent.url, "", roster);

    bridge.send({ type: "req", id: "c1", method: "connect", params: {} });
    await bridge.waitFor((f) => f.type === "res" && f.id === "c1", "hello-ok");

    bridge.send({
      type: "req",
      id: "s1",
      method: "chat.send",
      params: { sessionKey: "agent:coder:main", message: "run rm -rf /tmp/x" },
    });
    await bridge.waitFor((f) => f.type === "res" && f.id === "s1", "chat.send");

    // Upstream pushes the approval on the session's event stream. The fake
    // harness emits on session s1; drive it through a second bridge frame by
    // re-using prompt.submit's emit is not exposed, so instead verify the
    // unknown-id path here and the mapped path in the pure test below.
    bridge.send({
      type: "req",
      id: "r1",
      method: "exec.approval.resolve",
      params: { id: "nope", decision: "allow-once" },
    });
    const unknown = await bridge.waitFor((f) => f.type === "res" && f.id === "r1", "approve unknown");
    expect(unknown.ok).toBe(false);
    expect(String(at(unknown, "error.code"))).toContain("approval_not_found");
    expect(respondCalls).toHaveLength(0);
  });

  it("unknown methods return an explicit error, never a fake success", async () => {
    const agent = await startFakeHermesAgent({});
    const bridge = await openBridge(agent.url, "", roster);

    bridge.send({ type: "req", id: "c1", method: "connect", params: {} });
    await bridge.waitFor((f) => f.type === "res" && f.id === "c1", "hello-ok");

    bridge.send({ type: "req", id: "u1", method: "no.such.method", params: {} });
    const res = await bridge.waitFor((f) => f.type === "res" && f.id === "u1", "unknown method");
    expect(res.ok).toBe(false);
    expect(String(at(res, "error.message"))).toContain("no.such.method");
  });

  it("usage mapper totals only what analytics actually reports", async () => {
    const { usageRowsFromAnalytics } = await import("../../server/hermes-agent/bridge");
    const { sessions, totals, daily } = usageRowsFromAnalytics(
      {
        daily: [
          { day: "2026-12-13", input_tokens: 100, output_tokens: 50, estimated_cost: 0.5, actual_cost: 0 },
          { day: "2026-12-14", input_tokens: 200, output_tokens: 100, estimated_cost: 1.5, actual_cost: 1.25 },
        ],
        by_model: [
          { model: "coder", billing_provider: "custom:9router", input_tokens: 300, output_tokens: 150, estimated_cost: 2, actual_cost: 1.25, api_calls: 7, tool_call_count: 3 },
        ],
        totals: { total_input: 300, total_output: 150, total_estimated_cost: 2, total_actual_cost: 1.25 },
      },
      [{ id: "coder", profile: "coder" }],
    );
    expect(totals.totalTokens).toBe(450);
    expect(totals.totalCost).toBe(1.25);
    expect(daily[1].totalCost).toBe(1.25);
    expect(sessions[0].model).toBe("coder");
    expect(sessions[0].usage.toolUsage.totalCalls).toBe(3);
    // Analytics has no per-session message counts: they stay honestly zero.
    expect(sessions[0].usage.messageCounts.total).toBe(0);
  });

  it("loopback HTTP is allowed for the roster; remote HTTP is not", async () => {
    const { isLoopbackHostname, restSchemeForGatewayUrl } = await import(
      "../../server/hermes-agent/bridge"
    );
    expect(isLoopbackHostname("localhost")).toBe(true);
    expect(isLoopbackHostname("127.0.0.1")).toBe(true);
    expect(isLoopbackHostname("::1")).toBe(true);
    expect(isLoopbackHostname("ziro-nas.example.ts.net")).toBe(false);
    expect(restSchemeForGatewayUrl("ws://127.0.0.1:9120/api/ws")).toBe("http:");
    expect(restSchemeForGatewayUrl("wss://nas.example:10000/api/ws")).toBe("https:");
    expect(() => restSchemeForGatewayUrl("ws://nas.example:10000/api/ws")).toThrow(
      /loopback/,
    );
  });

  it("skills.update resolves the selected agent to its profile", async () => {
    const calls: Frame[] = [];
    const agent = await startFakeHermesAgent({});
    const bridge = await openBridge(agent.url, "", roster, async (call: RestCall) => {
      calls.push(call as Frame);
      return { ok: true };
    });

    bridge.send({ type: "req", id: "c1", method: "connect", params: {} });
    await bridge.waitFor((f) => f.type === "res" && f.id === "c1", "hello-ok");

    bridge.send({
      type: "req",
      id: "u1",
      method: "skills.update",
      params: { skillKey: "task-manager", agentId: "coder", enabled: false },
    });
    const res = await bridge.waitFor((f) => f.type === "res" && f.id === "u1", "skills.update");
    expect(res.ok).toBe(true);
    expect(calls).toEqual([
      expect.objectContaining({
        method: "PUT",
        path: "/api/skills/toggle",
        body: { name: "task-manager", enabled: false, profile: "coder" },
      }),
    ]);
  });

  it("cron.list preserves per-profile ownership", async () => {
    const { mergeCronJobsByAgent } = await import("../../server/hermes-agent/bridge");
    const job = (id: string, name: string) => ({
      id,
      name,
      prompt: name,
      schedule: "0 9 * * *",
      enabled: true,
      state: "scheduled",
    });
    const merged = mergeCronJobsByAgent({
      architect: [job("a1", "Architect job")],
      coder: [job("c1", "Coder job")],
    });
    expect(merged.map((j: { id: string; agentId: string }) => `${j.id}@${j.agentId}`)).toEqual([
      "a1@architect",
      "c1@coder",
    ]);
  });

  it("usage merges every profile and attributes launch rows to the alias desk", async () => {
    const { mergeUsageAnalyticsByProfile, usageRowsFromAnalytics } = await import(
      "../../server/hermes-agent/bridge"
    );
    const reportFor = (input: number, cost: number) => ({
      daily: [{ day: "2026-12-14", input_tokens: input, output_tokens: 10, estimated_cost: cost, actual_cost: 0 }],
      by_model: [{ model: "m", billing_provider: "p", input_tokens: input, output_tokens: 10, estimated_cost: cost, actual_cost: 0 }],
      totals: { total_input: input, total_output: 10, total_estimated_cost: cost, total_actual_cost: 0 },
    });
    const merged = mergeUsageAnalyticsByProfile([
      { profile: "", analytics: reportFor(100, 0.5) },
      { profile: "coder", analytics: reportFor(7, 0.25) },
    ]);
    expect(merged.daily).toHaveLength(1);
    expect(merged.daily[0].input_tokens).toBe(107);
    expect(merged.totals.total_input).toBe(107);
    expect(merged.by_model.map((r: { profile: string }) => r.profile)).toEqual(["", "coder"]);

    const { sessions } = usageRowsFromAnalytics(merged, [
      { id: "architect", profile: "architect", aliasProfile: "default", isDefault: true },
      { id: "coder", profile: "coder" },
    ]);
    expect(sessions.map((s: { agentId: string | null }) => s.agentId)).toEqual([
      "architect",
      "coder",
    ]);
  });

  it("usage window honors the selected inclusive date range", async () => {
    const { usageWindowFromRange, filterAnalyticsByWindow } = await import(
      "../../server/hermes-agent/bridge"
    );
    // Inclusive span: Dec 1..Dec 7 is 7 days, not 6.
    const window = usageWindowFromRange({
      startDate: "2026-12-01",
      endDate: "2026-12-07",
    });
    expect(window.startDate).toBe("2026-12-01");
    expect(window.endDate).toBe("2026-12-07");
    expect(window.spanDays).toBe(7);
    expect(window.fetchDays).toBeGreaterThanOrEqual(7);

    const analytics = {
      daily: [
        { day: "2026-11-30", input_tokens: 5, output_tokens: 1, estimated_cost: 0.1, actual_cost: 0 },
        { day: "2026-12-01", input_tokens: 100, output_tokens: 10, estimated_cost: 0.5, actual_cost: 0 },
        { day: "2026-12-07", input_tokens: 7, output_tokens: 2, estimated_cost: 0.25, actual_cost: 0 },
        { day: "2026-12-08", input_tokens: 9, output_tokens: 1, estimated_cost: 0.1, actual_cost: 0 },
      ],
      by_model: [],
      totals: { total_input: 999, total_output: 999, total_estimated_cost: 99, total_actual_cost: 99 },
    };
    const clipped = filterAnalyticsByWindow(analytics, window);
    expect(clipped.daily.map((r: { day: string }) => r.day)).toEqual([
      "2026-12-01",
      "2026-12-07",
    ]);
    // Totals are recomputed from the clipped window, not the rolling fetch.
    expect(clipped.totals.total_input).toBe(107);
    expect(clipped.totals.total_estimated_cost).toBeCloseTo(0.75);
  });

  it("approval resolve is pinned to the requesting session", async () => {
    const respondCalls: Frame[] = [];
    // The fake harness emits every event with session_id "s1", so the created
    // session must use that id for the bridge to route approval.request.
    const agent = await startFakeHermesAgent({
      "session.create": () => ({ session_id: "s1" }),
      "prompt.submit": (_params, emit) => {
        emit("approval.request", {
          request_id: "req-1",
          command: "rm -rf /tmp/x",
          cwd: "/tmp",
        });
        return {};
      },
      "approval.respond": (params) => {
        respondCalls.push(params);
        return { resolved: 1 };
      },
    });
    const bridge = await openBridge(agent.url, "", roster);

    bridge.send({ type: "req", id: "c1", method: "connect", params: {} });
    await bridge.waitFor((f) => f.type === "res" && f.id === "c1", "hello-ok");

    bridge.send({
      type: "req",
      id: "s1",
      method: "chat.send",
      params: { sessionKey: "agent:coder:main", message: "run rm -rf /tmp/x" },
    });
    await bridge.waitFor((f) => f.type === "res" && f.id === "s1", "chat.send");
    const requested = await bridge.waitFor(
      (f) => f.type === "event" && f.event === "exec.approval.requested",
      "approval.requested",
    );
    expect(at(requested, "payload.request.agentId")).toBe("coder");
    expect(at(requested, "payload.request.sessionKey")).toBe("agent:coder:main");

    bridge.send({
      type: "req",
      id: "r1",
      method: "exec.approval.resolve",
      params: { id: "req-1", decision: "allow-always" },
    });
    const resolved = await bridge.waitFor(
      (f) => f.type === "res" && f.id === "r1",
      "exec.approval.resolve",
    );
    expect(resolved.ok).toBe(true);
    expect(respondCalls).toEqual([
      expect.objectContaining({ session_id: "s1", request_id: "req-1", choice: "always" }),
    ]);
    const resolvedEvent = await bridge.waitFor(
      (f) => f.type === "event" && f.event === "exec.approval.resolved",
      "approval.resolved",
    );
    expect(at(resolvedEvent, "payload.decision")).toBe("allow-always");
  });
});
