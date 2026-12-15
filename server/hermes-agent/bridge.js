/**
 * Translates the Hermes3D gateway protocol into hermes-agent's JSON-RPC 2.0 API.
 *
 * hermes-agent has no server that speaks the Hermes3D protocol — that protocol
 * came from OpenClaw. Rather than run a separate adapter process, this module
 * presents a virtual upstream to `gateway-proxy.js`: it exposes the small slice
 * of the `ws` WebSocket surface the proxy actually uses (`readyState`, `send`,
 * `close`, `terminate`, and the open/message/close/error events), so the proxy's
 * connect handling and lifecycle stay untouched.
 *
 * Hermes3D talks in agents and session keys; hermes-agent talks in runtime
 * session ids. A hermes-agent backend is a single agent, so the fleet is
 * synthesised as one entry and session keys are mapped onto runtime sessions
 * that are created or resumed on first use.
 */

const { EventEmitter } = require("node:events");
const { createHash, randomUUID } = require("node:crypto");

const { HermesAgentJsonRpcClient, redactUrl } = require("./jsonrpc-client");
const { createOfficeSpeechSubscriber } = require("./office-speech");
const {
  KANBAN_TASK_ID_PREFIX,
  toHermes3dKanbanTaskRecord,
  toHermes3dKanbanTasks,
  toKanbanPatchBody,
  kanbanRequest,
} = require("./kanban");
const { restRequest } = require("./rest-client");

/** Mirrors the numeric WebSocket readyState constants the proxy compares against. */
const CONNECTING = 0;
const OPEN = 1;
const CLOSED = 3;

const AGENT_ID = "hermes";
const AGENT_NAME = "Hermes";
const MAIN_KEY = "main";
const MAIN_SESSION_KEY = `agent:${AGENT_ID}:${MAIN_KEY}`;

/** hermes-agent's `session.create` / `session.resume` can be slow on a cold profile. */
const SESSION_RPC_TIMEOUT_MS = 60_000;

/**
 * The slice of the `ws` WebSocket surface `gateway-proxy.js` relies on.
 *
 * @typedef {import("node:events").EventEmitter & {
 *   readyState: number,
 *   send: (raw: string) => void,
 *   close: (code?: number, reason?: string) => void,
 *   terminate: () => void,
 * }} HermesAgentUpstream
 */

const resOk = (id, payload) => ({ type: "res", id, ok: true, payload: payload ?? {} });
const resErr = (id, code, message) => ({ type: "res", id, ok: false, error: { code, message } });

const asString = (value, fallback = "") =>
  typeof value === "string" && value.trim() ? value.trim() : fallback;

const errorMessage = (err) => {
  if (!err) return "hermes-agent request failed";
  if (typeof err === "string") return err;
  return err.message || String(err);
};

/** hermes-agent history rows use `text`; Hermes3D expects `content`. */
const toHermes3dMessages = (messages) => {
  if (!Array.isArray(messages)) return [];
  return messages
    .filter((m) => m && (m.role === "user" || m.role === "assistant"))
    .map((m) => ({
      role: m.role,
      content: typeof m.text === "string" ? m.text : String(m.content ?? ""),
    }));
};

const parseTimestampMs = (value) => {
  if (typeof value !== "string" || !value.trim()) return undefined;
  const parsed = Date.parse(value);
  return Number.isNaN(parsed) ? undefined : parsed;
};

const DURATION_UNIT_MS = { s: 1000, m: 60_000, h: 3_600_000, d: 86_400_000 };

/**
 * hermes-agent stores a schedule as one string; Hermes3D wants a tagged union.
 *
 * The string is a 5-field cron expression, a duration such as "30m", or an ISO
 * timestamp for a one-shot job.
 */
const toHermes3dSchedule = (raw) => {
  const value = asString(raw);
  if (!value) return { kind: "cron", expr: "" };

  const duration = /^every\s+(\d+)\s*([smhd])$/i.exec(value) || /^(\d+)\s*([smhd])$/i.exec(value);
  if (duration) {
    const unit = DURATION_UNIT_MS[duration[2].toLowerCase()];
    if (unit) return { kind: "every", everyMs: Number(duration[1]) * unit };
  }

  if (value.split(/\s+/).length === 5) return { kind: "cron", expr: value };

  const at = parseTimestampMs(value);
  if (at !== undefined) return { kind: "at", at: value };

  return { kind: "cron", expr: value };
};

const CRON_STATUSES = new Set(["ok", "error", "skipped"]);

/**
 * Translate hermes-agent cron rows into Hermes3D's `CronJobSummary`.
 *
 * The two shapes disagree on nearly every field: hermes-agent uses `job_id`, a
 * schedule string, `prompt_preview`, ISO timestamps, and a `state` *string*,
 * while Hermes3D expects `id`, a schedule object, a `payload` object, epoch
 * milliseconds, and a `state` object. Forwarding the raw rows crashes the
 * office task board, which reads `job.payload.kind` unguarded.
 */
const toHermes3dCronJobs = (jobs, agentId = AGENT_ID) => {
  if (!Array.isArray(jobs)) return [];
  return jobs
    .filter((job) => job && typeof job === "object")
    .map((job) => {
      const nextRunAtMs = parseTimestampMs(job.next_run_at);
      const lastRunAtMs = parseTimestampMs(job.last_run_at);
      const lastStatus = asString(job.last_status).toLowerCase();
      const lastError = asString(job.last_fire_error) || asString(job.last_delivery_error);
      const message =
        asString(job.prompt_preview) || asString(job.name) || "Scheduled job";

      return {
        id: asString(job.job_id) || asString(job.id),
        name: asString(job.name) || asString(job.job_id) || "Scheduled job",
        agentId,
        description: asString(job.prompt_preview) || undefined,
        enabled: job.enabled !== false,
        updatedAtMs: lastRunAtMs ?? nextRunAtMs ?? Date.now(),
        schedule: toHermes3dSchedule(job.schedule),
        sessionTarget: "isolated",
        wakeMode: "next-heartbeat",
        payload: { kind: "agentTurn", message },
        state: {
          ...(nextRunAtMs !== undefined ? { nextRunAtMs } : {}),
          ...(lastRunAtMs !== undefined ? { lastRunAtMs } : {}),
          ...(asString(job.state).toLowerCase() === "running"
            ? { runningAtMs: Date.now() }
            : {}),
          ...(CRON_STATUSES.has(lastStatus) ? { lastStatus } : {}),
          ...(lastError ? { lastError } : {}),
        },
        delivery: { mode: asString(job.deliver) && job.deliver !== "none" ? "announce" : "none" },
      };
    })
    .filter((job) => job.id);
};

/**
 * Build the REST URL for the profile registry from the gateway base URL.
 *
 * The user's instruction was to avoid changing the Hermes Agent core, so the
 * bridge reads the registry Hermes already exposes over HTTP. Accept both
 * the bare origin and the full `/api/ws` URL that the JSON-RPC client uses.
 */
const buildProfilesRestUrl = (baseUrl) => {
  const raw = typeof baseUrl === "string" ? baseUrl.trim() : "";
  if (!raw) throw new Error("hermes-agent URL is empty.");
  const parsed = new URL(raw);
  if (parsed.protocol === "wss:") parsed.protocol = "https:";
  if (parsed.protocol === "ws:") parsed.protocol = "http:";
  const path = parsed.pathname.replace(/\/+$/, "");
  parsed.pathname = path.endsWith("/api/ws")
    ? path.slice(0, -"/api/ws".length) + "/api/profiles"
    : path
      ? `${path}/api/profiles`
      : "/api/profiles";
  parsed.search = "";
  parsed.hash = "";
  return parsed.toString();
};

/**
 * Whether a roster/config REST URL may use plain HTTP: only loopback hosts.
 * The JSON-RPC client already accepts ws:// for local backends, and the
 * roster loader rejecting http there silently hid every profile behind the
 * single-agent fallback. Loopback-only keeps the session token off the wire
 * on any real network.
 */
const isLoopbackHostname = (hostname) => {
  const host = asString(hostname).toLowerCase();
  return host === "localhost" || host === "127.0.0.1" || host === "::1" || host === "[::1]";
};

/**
 * Decide the REST scheme for a gateway URL: https for wss/https, http only
 * for loopback ws/http. Throws for anything else.
 */
const restSchemeForGatewayUrl = (baseUrl) => {
  const parsed = new URL(String(baseUrl ?? ""));
  const isSecure = parsed.protocol === "wss:" || parsed.protocol === "https:";
  if (isSecure) return "https:";
  if ((parsed.protocol === "ws:" || parsed.protocol === "http:") && isLoopbackHostname(parsed.hostname)) {
    return "http:";
  }
  throw new Error(
    `Unsupported REST scheme ${parsed.protocol} for host ${parsed.hostname}; use wss:// or a loopback ws:// URL.`,
  );
};

/** Used when the REST profile registry is unavailable or fails. */
const fallbackAgent = () => ({
  id: AGENT_ID,
  name: AGENT_NAME,
  workspace: "",
  identity: { name: AGENT_NAME, emoji: "🤖" },
  role: "",
  profile: "",
  aliasProfile: "",
  isDefault: false,
  model: "",
  provider: "",
});

/** Title-case a profile directory name for display ("allan" -> "Allan"). */
const toDisplayName = (name) =>
  name ? name.charAt(0).toUpperCase() + name.slice(1) : "";

/**
 * Turn hermes-agent's profile list into Hermes3D agents.
 *
 * A profile is the backend's unit of identity — its own model, skills, memory
 * and sessions — which is exactly what Hermes3D calls an agent. Collapsing them
 * into one entry hides the operator's whole fleet, so each profile gets a desk.
 *
 * The `profile` field is what routes sessions back; the default profile carries
 * an empty string because omitting `profile` means "launch profile" upstream.
 *
 * Launch-alias de-duplication: the profile flagged `is_default` is Hermes's
 * launch profile. It is folded into another profile's desk ONLY when the
 * backend explicitly marks that profile as an alias of the launch profile
 * (`alias_of`/`aliasOf`/`aliases` naming it). A shared model/provider is
 * not identity — profiles keep separate session/cron stores — so model
 * equality alone never folds. When folded, the target becomes the default
 * agent, keeps its own id for session-key routing, and the launch
 * profile's published turns are re-attributed to it. Upstream's profile
 * payload carries no such marker today, so on current backends every
 * profile (including `default`) keeps its own desk.
 */
const toHermes3dAgents = (profiles) => {
  if (!Array.isArray(profiles)) return [];
  const agents = profiles
    .filter((p) => p && typeof p === "object" && asString(p.name))
    .map((p) => {
      const name = asString(p.name);
      const isDefault = p.is_default === true;
      const display = asString(p.display_name) || toDisplayName(name);
      // The long profile descriptions read as a role ("Allan — technical
      // planner…"); keep the part after the dash so the desk label stays short.
      const description = asString(p.description);
      const role = description.includes("—")
        ? description.split("—").slice(1).join("—").trim()
        : description;
      return {
        id: name,
        name: display,
        workspace: asString(p.path),
        identity: { name: display, emoji: isDefault ? "🤖" : "🧑‍💻" },
        role,
        model: asString(p.model),
        provider: asString(p.provider),
        isDefault,
        profile: isDefault ? "" : name,
        aliasProfile: "",
      };
    });
  const launch = agents.find((a) => a.isDefault);
  if (!launch) return agents;
  // Only fold on an explicit backend alias marker (`alias_of` naming the
  // launch profile). Sharing a model/provider is not identity: distinct
  // profiles keep distinct session/cron stores, and folding on model match
  // alone silently reroutes roster-backed reads away from the launch store.
  const rawByName = new Map(
    profiles
      .filter((p) => p && typeof p === "object" && asString(p.name))
      .map((p) => [asString(p.name), p]),
  );
  const aliasTarget = agents.find((a) => {
    if (a.isDefault) return false;
    const raw = rawByName.get(a.id);
    const marker =
      asString(raw?.alias_of) || asString(raw?.aliasOf) || asString(raw?.aliases);
    if (!marker) return false;
    return marker === launch.id || marker === "default";
  });
  if (!aliasTarget) return agents;
  aliasTarget.isDefault = true;
  aliasTarget.aliasProfile = launch.id;
  return agents.filter((a) => a.id !== launch.id);
};

/* ------------------------------------------------------------------ *
 * REST-backed surfaces (config, agent files, cron, profiles, skills,
 * usage). None of these exist as JSON-RPC methods upstream, so the
 * bridge maps the Hermes3D gateway methods onto the dashboard REST API
 * on the same origin. Every mapper below is a pure function so the
 * unit tests can pin the shapes without a live backend.
 * ------------------------------------------------------------------ */

/** Agent persona files the UI edits, in the profile home root. */
const AGENT_FILE_NAMES = new Set([
  "AGENTS.md",
  "SOUL.md",
  "IDENTITY.md",
  "USER.md",
  "TOOLS.md",
  "HEARTBEAT.md",
  "MEMORY.md",
]);

const isRecord = (value) =>
  Boolean(value && typeof value === "object" && !Array.isArray(value));

const asRecord = (value) => (isRecord(value) ? value : null);

const asNumber = (value) => {
  const n = typeof value === "number" ? value : Number(value);
  return Number.isFinite(n) ? n : 0;
};

/**
 * Optimistic-concurrency hash for a config document. Upstream has no CAS,
 * so the bridge hashes the canonical JSON of what `config.get` returned and
 * refuses a write whose baseHash no longer matches that document.
 */
const configHashOf = (config) =>
  createHash("sha256").update(JSON.stringify(config ?? {})).digest("hex");

/**
 * Resolve the UI's selected range to an inclusive UTC date window plus the
 * number of days to ask upstream for. Upstream analytics only accepts a
 * rolling `days` window ending now, so an arbitrary historical range is
 * fetched with days covering from its end date back to its start, and the
 * merged rows are then clipped to [startDate, endDate] by the callers.
 * Both bounds are inclusive whole days: 2026-12-01..2026-12-07 is 7 days.
 */
const usageWindowFromRange = (params) => {
  const startDate = asString(params?.startDate);
  const endDate = asString(params?.endDate);
  const startMs = Date.parse(startDate);
  const endMs = Date.parse(endDate);
  if (Number.isFinite(startMs) && Number.isFinite(endMs)) {
    const startDay = Math.floor(startMs / 86_400_000);
    const endDay = Math.floor(endMs / 86_400_000);
    if (endDay >= startDay) {
      const spanDays = endDay - startDay + 1;
      const todayDay = Math.floor(Date.now() / 86_400_000);
      const daysNeeded = Math.max(1, todayDay - startDay + 1);
      return {
        startDate: new Date(startDay * 86_400_000).toISOString().slice(0, 10),
        endDate: new Date(endDay * 86_400_000).toISOString().slice(0, 10),
        spanDays: Math.min(366, spanDays),
        fetchDays: Math.min(366, daysNeeded),
      };
    }
  }
  const days = asNumber(params?.days);
  const fetchDays = days > 0 ? Math.min(366, Math.floor(days)) : 30;
  return { startDate: "", endDate: "", spanDays: fetchDays, fetchDays };
};

/** Analytics window in days from the UI's start/end range (default 30). */
const usageDaysFromRange = (params) => usageWindowFromRange(params).fetchDays;

/** Keep only rows whose `day`/`date` falls inside the inclusive window. */
const filterAnalyticsByWindow = (analytics, window) => {
  if (!window?.startDate || !window?.endDate) return analytics;
  const report = asRecord(analytics) ?? {};
  const daily = (Array.isArray(report.daily) ? report.daily : []).filter((row) => {
    const r = asRecord(row);
    const day = r ? asString(r.day) || asString(r.date) : "";
    return day >= window.startDate && day <= window.endDate;
  });
  // Totals and by_model aggregates have no per-day breakdown upstream, so
  // recompute totals from the clipped daily rows instead of forwarding the
  // rolling-window totals for a different period.
  const totals = {
    total_input: 0,
    total_output: 0,
    total_cache_read: 0,
    total_actual_cost: 0,
    total_estimated_cost: 0,
  };
  for (const row of daily) {
    const r = asRecord(row) ?? {};
    totals.total_input += asNumber(r.input_tokens);
    totals.total_output += asNumber(r.output_tokens);
    totals.total_cache_read += asNumber(r.cache_read_tokens);
    totals.total_actual_cost += asNumber(r.actual_cost);
    totals.total_estimated_cost += asNumber(r.estimated_cost);
  }
  return { ...report, daily, totals };
};

/** Parse the JSON document the UI sends as `raw`; {} for anything else. */
const parseRawJson = (raw) => {
  if (typeof raw !== "string" || !raw.trim()) return null;
  try {
    const parsed = JSON.parse(raw);
    return isRecord(parsed) ? parsed : null;
  } catch {
    return null;
  }
};

/** Deep-merge `patch` over `base` (objects merge, everything else replaces). */
const deepMerge = (base, patch) => {
  if (!isRecord(base) || !isRecord(patch)) return patch;
  const out = { ...base };
  for (const [key, value] of Object.entries(patch)) {
    out[key] = isRecord(value) && isRecord(out[key]) ? deepMerge(out[key], value) : value;
  }
  return out;
};

/** Hermes3D cron schedule -> the schedule string hermes-agent stores. */
const fromHermes3dSchedule = (schedule) => {
  if (!isRecord(schedule)) return "";
  if (schedule.kind === "at") return asString(schedule.at);
  if (schedule.kind === "cron") return asString(schedule.expr);
  if (schedule.kind === "every") {
    const everyMs = asNumber(schedule.everyMs);
    if (everyMs <= 0) return "";
    if (everyMs % 86_400_000 === 0) return `every ${everyMs / 86_400_000}d`;
    if (everyMs % 3_600_000 === 0) return `every ${everyMs / 3_600_000}h`;
    if (everyMs % 60_000 === 0) return `every ${everyMs / 60_000}m`;
    return `every ${Math.round(everyMs / 1000)}s`;
  }
  return "";
};

/**
 * Hermes3D cron create input -> dashboard `CronJobCreate` body. Throws for
 * shapes upstream cannot represent (main-session targets, system events,
 * timed-out turns) instead of silently dropping them.
 */
const toUpstreamCronCreate = (input) => {
  const payload = asRecord(input?.payload);
  if (!payload) throw new Error("Cron job payload is required.");
  if (payload.kind === "systemEvent") {
    throw new Error(
      "Cron jobs targeting the main session (systemEvent) are not supported by hermes-agent; use an isolated agent turn.",
    );
  }
  if (payload.kind !== "agentTurn") {
    throw new Error(`Unsupported cron payload kind: ${asString(payload.kind) || "(none)"}`);
  }
  const message = asString(payload.message);
  if (!message) throw new Error("Cron job message is required.");
  const schedule = fromHermes3dSchedule(input?.schedule);
  if (!schedule) throw new Error("Cron job schedule is required.");
  const delivery = asRecord(input?.delivery);
  const deliver =
    delivery && delivery.mode === "announce"
      ? asString(delivery.channel) || "local"
      : "local";
  return {
    prompt: message,
    schedule,
    name: asString(input?.name),
    deliver,
    ...(asString(payload.model) ? { model: asString(payload.model) } : {}),
  };
};

/** Kanban-backed tasks get a prefixed id; cron jobs are the office board too. */
const toHermes3dCronJob = (job, agentId = AGENT_ID) => {
  const rows = toHermes3dCronJobs([job], agentId);
  return rows[0] ?? null;
};

/** Dashboard cron job row -> Hermes3D `CronJobSummary` (either row dialect). */
const toHermes3dCronJobsFromRest = (jobs, agentId = AGENT_ID) => {
  if (!Array.isArray(jobs)) return [];
  const normalized = jobs.map((job) => {
    if (!isRecord(job)) return job;
    return {
      ...job,
      // REST dialect uses `id` + `prompt`; RPC dialect uses `job_id` + `prompt_preview`.
      job_id: asString(job.job_id) || asString(job.id),
      prompt_preview:
        asString(job.prompt_preview) || asString(job.prompt) || asString(job.name),
      last_status: asString(job.last_status) || asString(job.lastStatus),
      next_run_at: asString(job.next_run_at) || asString(job.nextRunAt),
      last_run_at: asString(job.last_run_at) || asString(job.lastRunAt),
    };
  });
  return toHermes3dCronJobs(normalized, agentId);
};

/**
 * Per-agent cron lists -> one flat list with ownership preserved. The
 * aggregate `profile=all` endpoint merges every profile's jobs without
 * saying who owns them, so cron.list fetches per profile instead and
 * tags each row with its owning agent here.
 */
const mergeCronJobsByAgent = (listsByAgentId) => {
  if (!isRecord(listsByAgentId)) return [];
  const out = [];
  for (const [agentId, jobs] of Object.entries(listsByAgentId)) {
    if (!Array.isArray(jobs)) continue;
    out.push(...toHermes3dCronJobsFromRest(jobs, agentId));
  }
  return out;
};

/**
 * Merge per-profile usage analytics reports into one fleet report.
 *
 * `/api/analytics/usage` reads exactly one profile's session store (the
 * profile named by ?profile=, else the launch profile's), so a fleet-wide
 * total needs one call per roster profile. Daily rows are summed per
 * calendar day and each profile's by_model rows are tagged with the
 * owning Hermes3D agent before `usageRowsFromAnalytics` maps them.
 * Reports are { analytics, profile } pairs; the profile named "" is the
 * launch profile.
 */
const mergeUsageAnalyticsByProfile = (reports) => {
  const list = Array.isArray(reports) ? reports : [];
  const dailyByDate = new Map();
  const byModel = [];
  const totals = {
    total_input: 0,
    total_output: 0,
    total_cache_read: 0,
    total_actual_cost: 0,
    total_estimated_cost: 0,
  };
  const add = (target, key, value) => {
    target[key] = (asNumber(target[key]) || 0) + asNumber(value);
  };
  for (const entry of list) {
    const report = asRecord(entry?.analytics) ?? {};
    const profile = asString(entry?.profile);
    for (const row of Array.isArray(report.daily) ? report.daily : []) {
      const r = asRecord(row);
      if (!r) continue;
      const date = asString(r.day) || asString(r.date);
      if (!date) continue;
      const acc = dailyByDate.get(date) ?? { day: date };
      add(acc, "input_tokens", r.input_tokens);
      add(acc, "output_tokens", r.output_tokens);
      add(acc, "cache_read_tokens", r.cache_read_tokens);
      add(acc, "reasoning_tokens", r.reasoning_tokens);
      add(acc, "estimated_cost", r.estimated_cost);
      add(acc, "actual_cost", r.actual_cost);
      add(acc, "sessions", r.sessions);
      add(acc, "api_calls", r.api_calls);
      dailyByDate.set(date, acc);
    }
    for (const row of Array.isArray(report.by_model) ? report.by_model : []) {
      const r = asRecord(row);
      if (!r) continue;
      byModel.push({ ...r, profile: asString(r.profile) || profile });
    }
    const t = asRecord(report.totals) ?? {};
    add(totals, "total_input", t.total_input);
    add(totals, "total_output", t.total_output);
    add(totals, "total_cache_read", t.total_cache_read);
    add(totals, "total_actual_cost", t.total_actual_cost);
    add(totals, "total_estimated_cost", t.total_estimated_cost);
  }
  return {
    daily: [...dailyByDate.values()].sort((a, b) => a.day.localeCompare(b.day)),
    by_model: byModel,
    totals,
  };
};

/** One hermes-agent skill row -> Hermes3D `SkillStatusEntry` with safe defaults. */
const toHermes3dSkillEntry = (skill) => {
  const row = asRecord(skill);
  if (!row) return null;
  const name = asString(row.name);
  if (!name) return null;
  const emptyReqs = { bins: [], anyBins: [], env: [], config: [], os: [] };
  const reqs = (value) => ({ ...emptyReqs, ...(isRecord(value) ? value : {}) });
  const enabled = row.enabled !== false && row.disabled !== true;
  return {
    name,
    description: asString(row.description),
    source: asString(row.source) || asString(row.provenance) || "agent",
    bundled: row.bundled === true || asString(row.provenance) === "bundled",
    filePath: asString(row.filePath) || asString(row.path) || "",
    baseDir: asString(row.baseDir) || asString(row.dir) || "",
    skillKey: name,
    ...(asString(row.primaryEnv) || asString(row.primary_env)
      ? { primaryEnv: asString(row.primaryEnv) || asString(row.primary_env) }
      : {}),
    ...(asString(row.homepage) ? { homepage: asString(row.homepage) } : {}),
    always: row.always === true,
    disabled: !enabled,
    blockedByAllowlist: row.blockedByAllowlist === true,
    eligible: row.eligible !== false && enabled,
    requirements: reqs(row.requirements),
    missing: reqs(row.missing),
    configChecks: Array.isArray(row.configChecks) ? row.configChecks : [],
    install: Array.isArray(row.install) ? row.install : [],
  };
};

/**
 * Dashboard usage analytics -> Hermes3D `sessions.usage` / `usage.cost`
 * shapes. `sessions` rows carry only the token/cost fields the analytics
 * endpoint actually returns; counts the endpoint does not provide stay zero
 * rather than being invented.
 */
const usageRowsFromAnalytics = (analytics, agents = []) => {
  const report = asRecord(analytics) ?? {};
  const daily = Array.isArray(report.daily) ? report.daily : [];
  const byModel = Array.isArray(report.by_model) ? report.by_model : [];
  const totals = asRecord(report.totals) ?? {};
  const agentIdFor = (profile) => {
    const hit = agents.find((a) => a.id === profile || asString(a.profile) === profile);
    if (hit) return hit.id;
    // Launch-profile rows (profile "") belong to the alias desk that folded
    // the launch profile in, else to the default agent.
    if (!profile) {
      const alias = agents.find((a) => asString(a.aliasProfile));
      if (alias) return alias.id;
      const dflt = agents.find((a) => a.isDefault);
      if (dflt) return dflt.id;
    }
    return profile || "";
  };
  const sumDaily = (pick) => daily.reduce((sum, row) => sum + asNumber(pick(asRecord(row) ?? {})), 0);

  const dailyCost = daily
    .map((row) => {
      const r = asRecord(row) ?? {};
      const input = asNumber(r.input_tokens);
      const output = asNumber(r.output_tokens);
      const totalCost = asNumber(r.actual_cost) || asNumber(r.estimated_cost);
      return {
        date: asString(r.day) || asString(r.date),
        input,
        output,
        cacheRead: asNumber(r.cache_read_tokens),
        totalTokens: input + output,
        totalCost,
        inputCost: 0,
        outputCost: 0,
        cacheReadCost: 0,
        cacheWriteCost: 0,
        totalCost,
      };
    })
    .filter((row) => row.date);

  const sessions = byModel.map((row, index) => {
    const r = asRecord(row) ?? {};
    const input = asNumber(r.input_tokens);
    const output = asNumber(r.output_tokens);
    const totalCost = asNumber(r.actual_cost) || asNumber(r.estimated_cost);
    const model = asString(r.model) || "unknown";
    const provider = asString(r.billing_provider) || asString(r.provider) || null;
    const profile = asString(r.profile);
    return {
      key: `agent:${agentIdFor(profile)}:usage:${model}:${index}`,
      label: model,
      agentId: agentIdFor(profile) || null,
      channel: "analytics",
      model,
      modelProvider: provider,
      providerOverride: null,
      origin: provider ? { provider } : null,
      modelOverride: null,
      updatedAt: asNumber(r.last_used_at) ? asNumber(r.last_used_at) * 1000 : null,
      usage: {
        input,
        output,
        cacheRead: asNumber(r.cache_read_tokens),
        reasoning: asNumber(r.reasoning_tokens),
        totalTokens: input + output,
        totalCost,
        inputCost: 0,
        outputCost: 0,
        cacheReadCost: 0,
        cacheWriteCost: 0,
        durationMs: 0,
        messageCounts: {
          total: 0,
          user: 0,
          assistant: 0,
          toolCalls: asNumber(r.tool_call_count),
          toolResults: 0,
          errors: 0,
        },
        toolUsage: { totalCalls: asNumber(r.tool_call_count), tools: [] },
        modelUsage: [
          {
            provider,
            model,
            count: asNumber(r.api_calls),
            totals: {
              input,
              output,
              cacheRead: asNumber(r.cache_read_tokens),
              cacheWrite: 0,
              totalTokens: input + output,
              totalCost,
              inputCost: 0,
              outputCost: 0,
              cacheReadCost: 0,
              cacheWriteCost: 0,
              durationMs: 0,
            },
          },
        ],
        dailyBreakdown: dailyCost.map((d) => ({ date: d.date, tokens: d.totalTokens, cost: d.totalCost })),
        dailyMessageCounts: [],
      },
    };
  });

  const totalInput = asNumber(totals.total_input) || sumDaily((r) => r.input_tokens);
  const totalOutput = asNumber(totals.total_output) || sumDaily((r) => r.output_tokens);
  const usageTotals = {
    input: totalInput,
    output: totalOutput,
    cacheRead: asNumber(totals.total_cache_read) || sumDaily((r) => r.cache_read_tokens),
    cacheWrite: 0,
    totalTokens: totalInput + totalOutput,
    totalCost:
      asNumber(totals.total_actual_cost) ||
      asNumber(totals.total_estimated_cost) ||
      dailyCost.reduce((sum, d) => sum + d.totalCost, 0),
    inputCost: 0,
    outputCost: 0,
    cacheReadCost: 0,
    cacheWriteCost: 0,
    durationMs: 0,
  };

  return { sessions, totals: usageTotals, daily: dailyCost };
};

const resolveDefaultAgentId = (agents) => {
  const explicit = agents.find((a) => a.isDefault);
  return explicit?.id ?? agents[0]?.id ?? AGENT_ID;
};

function createHermesAgentUpstream(options) {
  const {
    url,
    token,
    handshakeTimeoutMs,
    // Test-only seam: pre-resolved profile rows (same shape as the REST
    // /api/profiles payload). Production callers omit it and the roster is
    // loaded from REST. The plain-ws fake harness cannot serve that endpoint,
    // so unit tests inject the roster instead of inventing profiles in prod.
    rosterProfiles = null,
    log = () => {},
    logError = () => {},
  } = options || {};

  const upstream = /** @type {HermesAgentUpstream} */ (new EventEmitter());
  upstream.readyState = CONNECTING;

  let client;
  try {
    client = new HermesAgentJsonRpcClient({ url, token, handshakeTimeoutMs, log });
  } catch (err) {
    // Defer so the caller can attach listeners before the failure lands.
    setImmediate(() => upstream.emit("error", err));
    upstream.readyState = CLOSED;
    upstream.send = () => {};
    upstream.close = () => {};
    upstream.terminate = () => {};
    return upstream;
  }

  /** sessionKey -> { runtimeId, storedId, title } */
  const sessions = new Map();
  /** runtime session id -> sessionKey */
  const sessionKeyByRuntimeId = new Map();
  /**
   * Hermes3D agents, one per hermes-agent profile.
   *
   * Profiles are the backend's fleet: each is a fully isolated instance with
   * its own model, skills, memory, and session store. Resolved once at connect
   * because the set only changes when the operator creates or deletes one.
   */
  let agentRoster = [fallbackAgent()];
  let defaultAgentId = AGENT_ID;
  let rosterPromise = null;

  // The roster is loaded once per upstream connection and every roster-backed
  // method awaits the same promise. Without this gate a fast client can call
  // agents.list/sessions.list while handleConnect is still awaiting
  // loadAgentRoster() and receive the single-agent fallback.
  const ensureRoster = () => {
    rosterPromise ??= loadAgentRoster();
    return rosterPromise;
  };
  /** Optional feed of turns driven from other clients; see ./office-speech.js. */
  let officeSpeech = null;
  /** requestId -> { runtimeId, sessionKey } for approval.respond routing. */
  const pendingApprovals = new Map();
  /**
   * Test-only seam for the REST surfaces: when set, dashboard REST calls go
   * through this function instead of the network. Same return contract as
   * restRequest ({method, path, body} -> parsed JSON). Production omits it.
   */
  const { restOverride = null } = options || {};
  // Analytics is a full-table aggregation upstream; a cold call measured
  // past the default REST timeout live. Both usage methods share one
  // in-flight request per window and a short-lived cache so the UI's
  // parallel sessions.usage + usage.cost calls hit upstream once.
  const ANALYTICS_TIMEOUT_MS = 60_000;
  const ANALYTICS_CACHE_TTL_MS = 30_000;
  const analyticsCache = new Map();
  const analyticsAllCache = new Map();
  const api = (method, path, body, timeoutMs) => {
    const call = { method, path, body };
    if (typeof restOverride === "function") return restOverride(call);
    return restRequest({
      wsUrl: url,
      token,
      useLoopbackHost: client?.usedLoopbackHost,
      ...(timeoutMs ? { timeoutMs } : {}),
      ...call,
    });
  };
  const fetchUsageAnalytics = (days) => {
    const key = String(days);
    const hit = analyticsCache.get(key);
    if (hit && Date.now() - hit.at < ANALYTICS_CACHE_TTL_MS) return hit.promise;
    const promise = api("GET", `/api/analytics/usage?days=${days}`, undefined, ANALYTICS_TIMEOUT_MS)
      .then((analytics) => {
        analyticsCache.set(key, { at: Date.now(), promise: Promise.resolve(analytics) });
        return analytics;
      })
      .catch((err) => {
        analyticsCache.delete(key);
        throw err;
      });
    analyticsCache.set(key, { at: Date.now(), promise });
    return promise;
  };
  const fetchUsageAnalyticsAll = async (days) => {
    const key = String(days);
    const hit = analyticsAllCache.get(key);
    if (hit && Date.now() - hit.at < ANALYTICS_CACHE_TTL_MS) return hit.promise;
    const run = (async () => {
      // One analytics call per roster profile (launch profile first, unnamed),
      // merged fleet-wide. Alias-folded desks share the launch profile with
      // their alias target, so de-duplicate by profile string: the launch
      // store is read once and attributed to the alias desk by the mapper.
      await ensureRoster();
      const seen = new Set();
      const profiles = [];
      for (const agent of agentRoster) {
        const profile = asString(agent.profile);
        if (seen.has(profile)) continue;
        seen.add(profile);
        profiles.push(profile);
      }
      if (profiles.length === 0) profiles.push("");
      const reports = await Promise.all(
        profiles.map(async (profile) => ({
          profile,
          analytics: await api(
            "GET",
            `/api/analytics/usage?days=${days}${profile ? `&profile=${encodeURIComponent(profile)}` : ""}`,
            undefined,
            ANALYTICS_TIMEOUT_MS,
          ),
        })),
      );
      return mergeUsageAnalyticsByProfile(reports);
    })();
    const promise = run
      .then((merged) => {
        analyticsAllCache.set(key, { at: Date.now(), promise: Promise.resolve(merged) });
        return merged;
      })
      .catch((err) => {
        analyticsAllCache.delete(key);
        throw err;
      });
    analyticsAllCache.set(key, { at: Date.now(), promise });
    return promise;
  };
  /** runId -> { sessionKey, runtimeId, buffer, aborted } */
  const activeRuns = new Map();
  /** sessionKey -> runId, so session-scoped events find their run. */
  const runBySessionKey = new Map();

  let seq = 0;
  let closed = false;

  const emitFrame = (frame) => {
    if (closed) return;
    upstream.emit("message", JSON.stringify(frame));
  };

  const emitEvent = (event, payload) => {
    emitFrame({ type: "event", event, seq: seq++, payload });
  };

  const emitChat = (runId, sessionKey, state, extra) => {
    emitEvent("chat", { runId, sessionKey, state, ...extra });
  };

  // --- session mapping ------------------------------------------------------

  const rememberSession = (sessionKey, result) => {
    const runtimeId = asString(result?.session_id);
    if (!runtimeId) throw new Error("hermes-agent did not return a session id.");
    const entry = {
      runtimeId,
      storedId: asString(result?.stored_session_id) || asString(result?.session_key),
      title: asString(result?.info?.title) || asString(result?.title),
    };
    sessions.set(sessionKey, entry);
    sessionKeyByRuntimeId.set(runtimeId, sessionKey);
    return entry;
  };

  /**
   * Split `agent:<agentId>:<tail>` into the agent and the stored session id.
   */
  const parseSessionKey = (sessionKey) => {
    const parts = String(sessionKey ?? "").split(":");
    if (parts[0] !== "agent" || parts.length < 3) {
      return { agentId: defaultAgentId, tail: "" };
    }
    return { agentId: parts[1] || defaultAgentId, tail: parts.slice(2).join(":") };
  };

  /**
   * The `profile` value to send upstream for an agent.
   *
   * Empty means "the launch profile", which is what hermes-agent expects for
   * the default; naming it explicitly is unnecessary and, for a backend with no
   * profiles at all, would be rejected.
   */
  const profileForAgent = (agentId) => {
    const agent = agentRoster.find((a) => a.id === agentId);
    return agent ? asString(agent.profile) : "";
  };

  /**
   * Upstream profile hint for a cron mutation. Job ids are only unique
   * within a profile store, so run/remove must carry the owning profile
   * (explicit `profile`, else resolved from `agentId`, else the launch
   * profile's own name "default" when the owner is the launch desk).
   * Returns "" only when no owner can be determined.
   */
  const cronOwnerProfileFor = (params) => {
    const explicit = asString(params?.profile);
    if (explicit) return explicit;
    const agentId = asString(params?.agentId);
    if (agentId) {
      const agent =
        agentRoster.find((a) => a.id === agentId) ??
        agentRoster.find((a) => a.aliasProfile === agentId);
      if (agent) return asString(agent.profile) || "default";
    }
    return "";
  };

  /** Main session of whichever agent is default; the roster is known only at runtime. */
  const defaultMainKey = () => `agent:${defaultAgentId}:${MAIN_KEY}`;

  /**
   * Resolve the runtime session backing a Hermes3D session key, creating or
   * resuming one on hermes-agent the first time the key is used.
   *
   * The agent segment of the key selects the profile, so a prompt sent to
   * `agent:allan:main` runs with Allan's model, skills, and session store.
   */
  const ensureSession = async (sessionKey) => {
    const existing = sessions.get(sessionKey);
    if (existing?.runtimeId) return existing;

    const { agentId, tail } = parseSessionKey(sessionKey);
    const profile = profileForAgent(agentId);
    const scope = profile ? { profile } : {};

    // A key of the form `agent:<id>:<storedId>` refers to a stored hermes-agent
    // session; anything else starts a fresh one.
    if (tail && tail !== MAIN_KEY) {
      try {
        const resumed = await client.request(
          "session.resume",
          { session_id: tail, omit_messages: false, ...scope },
          SESSION_RPC_TIMEOUT_MS
        );
        return rememberSession(sessionKey, resumed);
      } catch (err) {
        log(`[hermes-agent] resume of "${tail}" failed, creating a new session: ${errorMessage(err)}`);
      }
    }

    const created = await client.request("session.create", scope, SESSION_RPC_TIMEOUT_MS);
    log(`[hermes-agent] session for "${sessionKey}" -> profile "${profile || "(default)"}"`);
    return rememberSession(sessionKey, created);
  };

  /**
   * Load the stored transcript for a Hermes3D session key via `session.resume`.
   *
   * `session.history` keyed by runtime id returns count 0 even after a turn
   * completes, and it rejects a stored id outright ("session not found"). The
   * durable transcript lives behind the stored session, so resume it with
   * `omit_messages: false`. The profile must be sent too — without it the
   * backend looks the stored session up in the launch namespace and also
   * answers "session not found". The profile is derived from the live roster
   * via the agent segment of the key; nothing is hard-coded here.
   */
  const loadTranscriptByResume = async (sessionKey, entry) => {
    const { agentId } = parseSessionKey(sessionKey);
    const profile = profileForAgent(agentId);
    return client.request(
      "session.resume",
      {
        session_id: entry.storedId || entry.runtimeId,
        omit_messages: false,
        ...(profile ? { profile } : {}),
      },
      SESSION_RPC_TIMEOUT_MS,
    );
  };

  // --- upstream event fan-out ----------------------------------------------

  client.on("event", (type, runtimeSessionId, payload) => {
    const sessionKey = sessionKeyByRuntimeId.get(runtimeSessionId);
    if (!sessionKey) return;
    const runId = runBySessionKey.get(sessionKey);
    const run = runId ? activeRuns.get(runId) : null;

    switch (type) {
      case "message.start":
        if (run) run.buffer = "";
        return;

      case "message.delta": {
        if (!run || run.aborted) return;
        const text = typeof payload?.text === "string" ? payload.text : "";
        if (!text) return;
        run.buffer += text;
        emitChat(runId, sessionKey, "delta", {
          message: { role: "assistant", content: run.buffer },
        });
        return;
      }

      case "message.complete": {
        if (!run) return;
        const finalText =
          typeof payload?.text === "string" && payload.text ? payload.text : run.buffer;
        if (run.aborted) {
          emitChat(runId, sessionKey, "aborted", {});
        } else if (payload?.status === "error" || payload?.error) {
          emitChat(runId, sessionKey, "error", {
            errorMessage: asString(payload?.error, "hermes-agent reported an error"),
          });
        } else {
          emitChat(runId, sessionKey, "final", {
            stopReason: "end_turn",
            message: { role: "assistant", content: finalText },
          });
          emitEvent("presence", {
            sessions: {
              recent: [{ key: sessionKey, updatedAt: Date.now() }],
              byAgent: [
                {
                  agentId: parseSessionKey(sessionKey).agentId,
                  recent: [{ key: sessionKey, updatedAt: Date.now() }],
                },
              ],
            },
          });
        }
        activeRuns.delete(runId);
        runBySessionKey.delete(sessionKey);
        return;
      }

      case "tool.start":
        if (!run) return;
        emitEvent("agent", {
          runId,
          sessionKey,
          stream: "tool",
          data: { phase: "start", name: asString(payload?.name), text: asString(payload?.context) },
        });
        return;

      case "tool.complete":
        if (!run) return;
        emitEvent("agent", {
          runId,
          sessionKey,
          stream: "tool",
          data: { phase: "complete", name: asString(payload?.name), text: asString(payload?.summary) },
        });
        return;

      case "reasoning.delta":
      case "thinking.delta":
        if (!run) return;
        emitEvent("agent", {
          runId,
          sessionKey,
          stream: "reasoning",
          data: { phase: "delta", text: typeof payload?.text === "string" ? payload.text : "" },
        });
        return;

      case "status.update":
        if (!run) return;
        emitEvent("agent", {
          runId,
          sessionKey,
          stream: "lifecycle",
          data: { phase: asString(payload?.kind, "status"), text: asString(payload?.text) },
        });
        return;

      case "approval.request": {
        const requestId = asString(payload?.request_id) || asString(payload?.id);
        const agentId = parseSessionKey(sessionKey).agentId;
        if (requestId) {
          pendingApprovals.set(requestId, { runtimeId: runtimeSessionId, sessionKey });
        }
        emitEvent("exec.approval.requested", {
          id: requestId,
          request: {
            command: asString(payload?.command),
            cwd: asString(payload?.cwd),
            host: asString(payload?.host),
            security: asString(payload?.security),
            ask: asString(payload?.ask),
            agentId,
            resolvedPath: asString(payload?.resolvedPath) || asString(payload?.resolved_path),
            sessionKey,
            choices: Array.isArray(payload?.choices) ? payload.choices : undefined,
          },
          createdAtMs: Date.now(),
          expiresAtMs: Date.now() + 120_000,
        });
        return;
      }

      case "error":
        if (!run) return;
        emitChat(runId, sessionKey, "error", {
          errorMessage: asString(payload?.message, "hermes-agent reported an error"),
        });
        activeRuns.delete(runId);
        runBySessionKey.delete(sessionKey);
        return;

      default:
    }
  });

  // --- method dispatch ------------------------------------------------------

  /** Load the fleet once per connection; REST supplies the roster Hermes 0.19 exposes. */
  const loadAgentRoster = async () => {
    if (Array.isArray(rosterProfiles)) {
      const mapped = toHermes3dAgents(rosterProfiles);
      if (mapped.length > 0) {
        agentRoster = mapped;
        defaultAgentId = resolveDefaultAgentId(mapped);
        log(`[hermes-agent] ${mapped.length} profile(s) mapped to agents: ${mapped.map((a) => a.id).join(", ")}`);
        return;
      }
    }
    try {
      const profilesUrl = new URL(buildProfilesRestUrl(url));
      // HTTPS everywhere; plain HTTP only for a loopback gateway (a direct
      // ws://127.0.0.1 backend), where the token never leaves the machine.
      const scheme = restSchemeForGatewayUrl(url);
      profilesUrl.protocol = scheme;
      const isHttp = scheme === "http:";
      const payload = await new Promise((resolve, reject) => {
        // Preserve the gateway host unless the JSON-RPC client already
        // negotiated the loopback-Host fallback for this backend; a
        // host-routed proxy must see its own name, not "localhost".
        const headers = {
          Connection: "close",
          Accept: "application/json",
          ...(client?.usedLoopbackHost ? { Host: "localhost" } : {}),
        };
        if (typeof token === "string" && token.trim()) {
          headers.Authorization = `Bearer ${token.trim()}`;
        }
        const transport = isHttp ? require("node:http") : require("node:https");
        const request = transport.request({
          protocol: profilesUrl.protocol,
          hostname: profilesUrl.hostname,
          ...(isHttp ? {} : { servername: profilesUrl.hostname }),
          port: profilesUrl.port ? Number(profilesUrl.port) : isHttp ? 80 : 443,
          path: `${profilesUrl.pathname}${profilesUrl.search}`,
          method: "GET",
          headers,
          timeout: SESSION_RPC_TIMEOUT_MS,
        }, (response) => {
          let body = "";
          response.setEncoding("utf8");
          response.on("data", (chunk) => { body += chunk; });
          response.on("end", () => {
            if (response.statusCode < 200 || response.statusCode >= 300) {
              reject(new Error(`HTTP ${response.statusCode}: ${body.slice(0, 300)}`));
              return;
            }
            try {
              resolve(JSON.parse(body));
            } catch (err) {
              reject(new Error(`Invalid /api/profiles JSON: ${errorMessage(err)}`));
            }
          });
          response.on("error", reject);
        });
        request.on("timeout", () => request.destroy(new Error("/api/profiles request timed out")));
        request.on("error", reject);
        request.end();
      });
      const profiles = Array.isArray(payload)
        ? payload
        : Array.isArray(payload?.profiles)
          ? payload.profiles
          : [];
      const mapped = toHermes3dAgents(profiles);
      if (mapped.length > 0) {
        agentRoster = mapped;
        defaultAgentId = resolveDefaultAgentId(mapped);
        log(`[hermes-agent] ${mapped.length} profile(s) mapped to agents: ${mapped.map((a) => a.id).join(", ")}`);
        return;
      }
      log("[hermes-agent] /api/profiles returned no agents; using a single agent");
    } catch (err) {
      log(`[hermes-agent] /api/profiles unavailable (${errorMessage(err)}); using a single agent`);
    }
  };

  /**
   * Relay a turn published by the office bridge plugin.
   *
   * The plugin names the profile that spoke, and Hermes3D names each agent
   * after its profile, so the two line up directly. A turn from a profile this
   * connection does not know about is dropped rather than guessed at.
   */
  const agentForPublishedProfile = (profile) =>
    agentRoster.find((a) => a.id === profile)
    // Turns published under the launch profile belong to its alias desk.
    ?? agentRoster.find((a) => a.aliasProfile === profile);

  const handlePublishedTurn = (turn) => {
    const agent = agentForPublishedProfile(turn.profile);
    if (!agent) {
      log(`[office-speech] no agent for profile "${turn.profile}"; turn ignored`);
      return;
    }
    emitEvent("office.speech", {
      agentId: agent.id,
      name: agent.name,
      text: turn.text,
      atMs: turn.atMs,
      sessionId: turn.sessionId,
    });
  };

  const handlePublishedTurnStart = (turn) => {
    const agent = agentForPublishedProfile(turn.profile);
    if (!agent) {
      log(`[office-speech] no agent for profile "${turn.profile}"; turn-start ignored`);
      return;
    }
    emitEvent("office.turn.start", {
      agentId: agent.id,
      name: agent.name,
      text: turn.text,
      atMs: turn.atMs,
      sessionId: turn.sessionId,
    });
  };

  const handlePublishedTurnEnd = (turn) => {
    const agent = agentForPublishedProfile(turn.profile);
    if (!agent) {
      log(`[office-speech] no agent for profile "${turn.profile}"; turn-end ignored`);
      return;
    }
    // Terminal frame for an empty/failed external turn: the desk was marked
    // running on turn-start and nothing else will mark it idle.
    emitEvent("office.turn.end", {
      agentId: agent.id,
      name: agent.name,
      text: turn.text,
      atMs: turn.atMs,
      sessionId: turn.sessionId,
    });
  };

  const startOfficeSpeech = () => {
    if (officeSpeech) return;
    officeSpeech = createOfficeSpeechSubscriber({
      url,
      token,
      onTurn: handlePublishedTurn,
      onTurnStart: handlePublishedTurnStart,
      onTurnEnd: handlePublishedTurnEnd,
      log,
    });
  };

  const handleConnect = async (id) => {
    await ensureRoster();
    // Only worth subscribing once the roster exists to map turns onto.
    startOfficeSpeech();
    const agents = agentRoster.map((a) => ({
      agentId: a.id,
      name: a.name,
      isDefault: a.id === defaultAgentId,
    }));
    return resOk(id, {
      type: "hello-ok",
      protocol: 3,
      // The client trusts this over the configured type once connected, so
      // report what the backend actually is — hermes-agent capabilities
      // (native kanban, profile fleet) hang off this detection.
      adapterType: "hermes-agent",
      features: {
        methods: [
          "agents.list",
          "agents.files.get",
          "agents.files.set",
          "sessions.list",
          "sessions.preview",
          "sessions.patch",
          "sessions.reset",
          "chat.send",
          "chat.abort",
          "chat.history",
          "agent.wait",
          "status",
          "config.get",
          "config.set",
          "config.patch",
          "exec.approvals.get",
          "exec.approvals.set",
          "exec.approval.resolve",
          "wake",
          "skills.status",
          "skills.install",
          "skills.update",
          "models.list",
          "tasks.list",
          "tasks.update",
          "tasks.create",
          "tasks.delete",
          "cron.list",
          "cron.add",
          "cron.remove",
          "cron.run",
          "agents.create",
          "agents.update",
          "agents.delete",
          "sessions.usage",
          "usage.cost",
        ],
        events: ["chat", "agent", "presence", "heartbeat", "cron", "office.speech", "office.turn.start", "office.turn.end"],
      },
      snapshot: {
        health: { agents, defaultAgentId },
        sessionDefaults: { mainKey: MAIN_KEY },
      },
      auth: { role: "operator", scopes: ["operator.admin", "operator.approvals"] },
      policy: { tickIntervalMs: 30_000 },
    });
  };

  const handleMethod = async (method, params, id) => {
    const p = params || {};

    if (
      method === "agents.list" ||
      method === "sessions.list" ||
      method === "sessions.preview" ||
      method === "sessions.patch" ||
      method === "chat.send" ||
      method === "chat.history" ||
      method === "chat.abort" ||
      method === "agent.wait"
    ) {
      await ensureRoster();
    }

    switch (method) {
      case "agents.list":
        return resOk(id, {
          defaultId: defaultAgentId,
          mainKey: MAIN_KEY,
          agents: agentRoster.map(({ id: agentId, name, workspace, identity, role, model, provider }) => ({
            id: agentId,
            name,
            workspace,
            identity,
            role,
            model,
            provider,
          })),
        });

      case "agents.files.get": {
        const agentId = asString(p.agentId);
        const name = asString(p.name);
        if (!agentId || !name) {
          return resErr(id, "hermes_agent.agent_file_invalid", "agentId and name are required.");
        }
        if (!AGENT_FILE_NAMES.has(name)) {
          return resErr(
            id,
            "hermes_agent.agent_file_invalid",
            `Unsupported agent file: ${name}`,
          );
        }
        await ensureRoster();
        const agent = agentRoster.find((a) => a.id === agentId);
        if (!agent) {
          return resErr(id, "hermes_agent.agent_not_found", `Unknown agent: ${agentId}`);
        }
        const workspace = asString(agent.workspace);
        const filePath = workspace ? `${workspace.replace(/\/+$/, "")}/${name}` : "";
        if (!filePath) {
          return resOk(id, {
            workspace: null,
            file: { missing: true, content: "", path: null },
          });
        }
        try {
          const result = await api(
            "GET",
            `/api/fs/read-text?path=${encodeURIComponent(filePath)}`,
          );
          const text = typeof result?.text === "string" ? result.text : "";
          return resOk(id, {
            workspace,
            file: { missing: false, content: text, path: filePath },
          });
        } catch (err) {
          if (err?.statusCode === 404) {
            return resOk(id, {
              workspace,
              file: { missing: true, content: "", path: filePath },
            });
          }
          return resErr(id, "hermes_agent.agent_file_read_failed", errorMessage(err));
        }
      }

      case "agents.files.set": {
        const agentId = asString(p.agentId);
        const name = asString(p.name);
        if (!agentId || !name) {
          return resErr(id, "hermes_agent.agent_file_invalid", "agentId and name are required.");
        }
        if (!AGENT_FILE_NAMES.has(name)) {
          return resErr(
            id,
            "hermes_agent.agent_file_invalid",
            `Unsupported agent file: ${name}`,
          );
        }
        await ensureRoster();
        const agent = agentRoster.find((a) => a.id === agentId);
        if (!agent) {
          return resErr(id, "hermes_agent.agent_not_found", `Unknown agent: ${agentId}`);
        }
        const workspace = asString(agent.workspace);
        const filePath = workspace ? `${workspace.replace(/\/+$/, "")}/${name}` : "";
        if (!filePath) {
          return resErr(
            id,
            "hermes_agent.agent_file_write_failed",
            `Agent ${agentId} has no workspace path.`,
          );
        }
        try {
          await api("POST", "/api/fs/write-text", {
            path: filePath,
            content: typeof p.content === "string" ? p.content : String(p.content ?? ""),
          });
          return resOk(id, { ok: true, path: filePath });
        } catch (err) {
          return resErr(id, "hermes_agent.agent_file_write_failed", errorMessage(err));
        }
      }

      case "agents.create": {
        const name = asString(p.name);
        if (!name) {
          return resErr(id, "hermes_agent.agent_create_failed", "Agent name is required.");
        }
        await ensureRoster();
        try {
          const result = await api("POST", "/api/profiles", { name });
          const agentId = asString(result?.name) || asString(result?.agentId);
          if (!agentId) {
            return resErr(
              id,
              "hermes_agent.agent_create_failed",
              "hermes-agent did not return the created profile name.",
            );
          }
          rosterPromise = null;
          await ensureRoster();
          return resOk(id, {
            ok: true,
            agentId,
            name: agentId,
            workspace: asString(result?.path) || undefined,
          });
        } catch (err) {
          return resErr(id, "hermes_agent.agent_create_failed", errorMessage(err));
        }
      }

      case "agents.update": {
        const agentId = asString(p.agentId);
        const name = asString(p.name);
        if (!agentId || !name) {
          return resErr(
            id,
            "hermes_agent.agent_update_failed",
            "agentId and name are required.",
          );
        }
        await ensureRoster();
        const agent = agentRoster.find((a) => a.id === agentId);
        const profileName = agent ? asString(agent.profile) || agent.id : agentId;
        if (profileName === "default" || agentId === "default") {
          return resErr(
            id,
            "hermes_agent.agent_update_unsupported",
            "The default (launch) profile cannot be renamed through Hermes3D.",
          );
        }
        try {
          const result = await api(
            "PATCH",
            `/api/profiles/${encodeURIComponent(profileName)}`,
            { new_name: name },
          );
          rosterPromise = null;
          await ensureRoster();
          return resOk(id, {
            ok: true,
            id: asString(result?.name) || name,
            name: asString(result?.name) || name,
          });
        } catch (err) {
          return resErr(id, "hermes_agent.agent_update_failed", errorMessage(err));
        }
      }

      case "agents.delete": {
        const agentId = asString(p.agentId);
        if (!agentId) {
          return resErr(id, "hermes_agent.agent_delete_failed", "agentId is required.");
        }
        await ensureRoster();
        const agent = agentRoster.find((a) => a.id === agentId);
        const profileName = agent ? asString(agent.profile) || agent.id : agentId;
        if (profileName === "default" || agentId === "default") {
          return resErr(
            id,
            "hermes_agent.agent_delete_unsupported",
            "The default (launch) profile cannot be deleted through Hermes3D.",
          );
        }
        try {
          await api("DELETE", `/api/profiles/${encodeURIComponent(profileName)}`);
          rosterPromise = null;
          await ensureRoster();
          return resOk(id, { ok: true, removedBindings: 0 });
        } catch (err) {
          if (err?.statusCode === 404) {
            return resErr(
              id,
              "hermes_agent.agent_not_found",
              `Agent profile not found: ${profileName}`,
            );
          }
          return resErr(id, "hermes_agent.agent_delete_failed", errorMessage(err));
        }
      }

      case "config.get": {
        await ensureRoster();
        const profile = asString(p.profile);
        const query = profile ? `?profile=${encodeURIComponent(profile)}` : "";
        try {
          const [configResult, rawResult] = await Promise.all([
            api("GET", `/api/config${query}`),
            api("GET", `/api/config/raw${query}`),
          ]);
          const config = asRecord(configResult) ?? {};
          return resOk(id, {
            config,
            hash: configHashOf(config),
            exists: true,
            path: asString(rawResult?.path) || null,
          });
        } catch (err) {
          return resErr(id, "hermes_agent.config_read_failed", errorMessage(err));
        }
      }

      case "config.patch": {
        const patchDoc = parseRawJson(p.raw) ?? (isRecord(p.config) ? p.config : null);
        if (!patchDoc) {
          return resErr(
            id,
            "hermes_agent.config_patch_invalid",
            "config.patch requires a JSON object in `raw` (or `config`).",
          );
        }
        const profile = asString(p.profile);
        const query = profile ? `?profile=${encodeURIComponent(profile)}` : "";
        try {
          await ensureRoster();
          const current = asRecord(await api("GET", `/api/config${query}`)) ?? {};
          const baseHash = asString(p.baseHash);
          if (baseHash && baseHash !== configHashOf(current)) {
            return resErr(
              id,
              "hermes_agent.config_changed",
              "Gateway config changed since last load; re-run config.get.",
            );
          }
          const next = deepMerge(current, patchDoc);
          await api("PUT", `/api/config${query}`, { config: next });
          return resOk(id, { hash: configHashOf(next) });
        } catch (err) {
          return resErr(id, "hermes_agent.config_patch_failed", errorMessage(err));
        }
      }

      case "config.set": {
        const nextDoc = parseRawJson(p.raw) ?? (isRecord(p.config) ? p.config : null);
        if (!nextDoc) {
          return resErr(
            id,
            "hermes_agent.config_set_invalid",
            "config.set requires a JSON object in `raw` (or `config`).",
          );
        }
        const profile = asString(p.profile);
        const query = profile ? `?profile=${encodeURIComponent(profile)}` : "";
        try {
          await ensureRoster();
          const current = asRecord(await api("GET", `/api/config${query}`)) ?? {};
          const baseHash = asString(p.baseHash);
          if (baseHash && baseHash !== configHashOf(current)) {
            return resErr(
              id,
              "hermes_agent.config_changed",
              "Gateway config changed since last load; re-run config.get.",
            );
          }
          await api("PUT", `/api/config${query}`, { config: nextDoc });
          return resOk(id, { hash: configHashOf(nextDoc) });
        } catch (err) {
          return resErr(id, "hermes_agent.config_set_failed", errorMessage(err));
        }
      }

      case "sessions.list": {
        // Each profile keeps its own session store, so the stored rows have to
        // be read per agent; they're local SQLite reads, so fan out in parallel.
        const perAgent = await Promise.all(
          agentRoster.map(async (agent) => {
            const profile = asString(agent.profile);
            let stored = [];
            try {
              const result = await client.request("session.list", {
                limit: 20,
                ...(profile ? { profile } : {}),
              });
              stored = Array.isArray(result?.sessions) ? result.sessions : [];
            } catch (err) {
              log(`[hermes-agent] session.list for "${agent.id}" failed: ${errorMessage(err)}`);
            }
            return [
              {
                key: `agent:${agent.id}:${MAIN_KEY}`,
                agentId: agent.id,
                updatedAt: Date.now(),
                displayName: "Main",
                origin: { label: agent.name, provider: asString(agent.provider) || undefined },
                modelProvider: asString(agent.provider) || undefined,
                model: asString(agent.model) || undefined,
              },
              ...stored.map((s) => ({
                key: `agent:${agent.id}:${asString(s.id)}`,
                agentId: agent.id,
                updatedAt: typeof s.started_at === "number" ? s.started_at * 1000 : null,
                displayName: asString(s.title, "Session"),
                origin: { label: agent.name, provider: asString(agent.provider) || undefined },
                modelProvider: asString(agent.provider) || undefined,
                model: asString(agent.model) || undefined,
              })),
            ];
          })
        );
        return resOk(id, { sessions: perAgent.flat() });
      }

      case "sessions.preview": {
        const keys = Array.isArray(p.keys) ? p.keys : [];
        const limit = typeof p.limit === "number" ? p.limit : 8;
        const maxChars = typeof p.maxChars === "number" ? p.maxChars : 240;
        const previews = await Promise.all(
          keys.map(async (key) => {
            const entry = sessions.get(key);
            if (!entry?.runtimeId) return { key, status: "empty", items: [] };
            try {
              const resumed = await loadTranscriptByResume(key, entry);
              const items = toHermes3dMessages(resumed?.messages)
                .slice(-limit)
                .map((m) => ({
                  role: m.role,
                  text: m.content.slice(0, maxChars),
                  timestamp: Date.now(),
                }));
              return { key, status: items.length ? "ok" : "empty", items };
            } catch {
              return { key, status: "empty", items: [] };
            }
          })
        );
        return resOk(id, { ts: Date.now(), previews });
      }

      case "sessions.patch": {
        const key = asString(p.key, defaultMainKey());
        const model = typeof p.model === "string" ? p.model.trim() : "";
        if (model) {
          try {
            const entry = await ensureSession(key);
            await client.request("config.set", {
              key: "model",
              value: model,
              session_id: entry.runtimeId,
            });
          } catch (err) {
            log(`[hermes-agent] model switch failed: ${errorMessage(err)}`);
          }
        }
        const patchedAgentId = parseSessionKey(key).agentId;
        const patchedAgent = agentRoster.find((a) => a.id === patchedAgentId);
        return resOk(id, {
          ok: true,
          key,
          entry: { thinkingLevel: p.thinkingLevel },
          resolved: {
            model: model || asString(patchedAgent?.model) || undefined,
            modelProvider: asString(patchedAgent?.provider) || asString(p.modelProvider) || undefined,
          },
        });
      }

      case "sessions.reset": {
        const key = asString(p.key, defaultMainKey());
        const entry = sessions.get(key);
        if (entry?.runtimeId) {
          sessionKeyByRuntimeId.delete(entry.runtimeId);
          try {
            await client.request("session.close", { session_id: entry.runtimeId });
          } catch {}
        }
        sessions.delete(key);
        return resOk(id, { ok: true });
      }

      case "chat.send": {
        const sessionKey = asString(p.sessionKey, defaultMainKey());
        const text =
          typeof p.message === "string" ? p.message.trim() : String(p.message ?? "").trim();
        const runId = asString(p.idempotencyKey) || randomUUID();
        if (!text) return resOk(id, { status: "no-op", runId });

        let entry;
        try {
          entry = await ensureSession(sessionKey);
        } catch (err) {
          return resErr(id, "hermes_agent.session_failed", errorMessage(err));
        }

        activeRuns.set(runId, { sessionKey, runtimeId: entry.runtimeId, buffer: "", aborted: false });
        runBySessionKey.set(sessionKey, runId);

        try {
          await client.request("prompt.submit", { session_id: entry.runtimeId, text });
        } catch (err) {
          activeRuns.delete(runId);
          runBySessionKey.delete(sessionKey);
          return resErr(id, "hermes_agent.prompt_failed", errorMessage(err));
        }

        return resOk(id, { status: "started", runId });
      }

      case "chat.abort": {
        const runId = asString(p.runId);
        const sessionKey = asString(p.sessionKey);
        const targets = runId
          ? [runId]
          : [...activeRuns.entries()]
              .filter(([, run]) => run.sessionKey === sessionKey)
              .map(([rid]) => rid);

        let aborted = 0;
        for (const rid of targets) {
          const run = activeRuns.get(rid);
          if (!run) continue;
          run.aborted = true;
          aborted += 1;
          try {
            await client.request("session.interrupt", { session_id: run.runtimeId });
          } catch (err) {
            log(`[hermes-agent] interrupt failed: ${errorMessage(err)}`);
          }
        }
        return resOk(id, { ok: true, aborted });
      }

      case "chat.history": {
        const sessionKey = asString(p.sessionKey, defaultMainKey());
        const entry = sessions.get(sessionKey);
        if (!entry?.runtimeId) return resOk(id, { sessionKey, messages: [] });
        try {
          const resumed = await loadTranscriptByResume(sessionKey, entry);
          return resOk(id, { sessionKey, messages: toHermes3dMessages(resumed?.messages) });
        } catch (err) {
          log(`[hermes-agent] session.resume failed: ${errorMessage(err)}`);
          return resOk(id, { sessionKey, messages: [] });
        }
      }

      case "agent.wait": {
        const runId = asString(p.runId);
        const timeoutMs = typeof p.timeoutMs === "number" ? p.timeoutMs : 30_000;
        const start = Date.now();
        while (activeRuns.has(runId) && Date.now() - start < timeoutMs) {
          await new Promise((r) => setTimeout(r, 100));
        }
        return resOk(id, { status: activeRuns.has(runId) ? "running" : "done" });
      }

      case "status": {
        const recent = [...sessions.keys()].map((key) => ({ key, updatedAt: Date.now() }));
        const byAgent = agentRoster.map((agent) => ({
          agentId: agent.id,
          recent: recent.filter((entry) => parseSessionKey(entry.key).agentId === agent.id),
        }));
        return resOk(id, { sessions: { recent, byAgent } });
      }

      case "wake": {
        const text = asString(p.text);
        if (!text) return resOk(id, { ok: true });
        try {
          const entry = await ensureSession(defaultMainKey());
          await client.request("prompt.submit", { session_id: entry.runtimeId, text });
        } catch (err) {
          log(`[hermes-agent] wake failed: ${errorMessage(err)}`);
        }
        return resOk(id, { ok: true });
      }

      case "models.list": {
        // The picker keys options as  and the roster seeds
        // each agent with  (e.g. custom:9router/architect),
        // so every entry MUST carry its provider. Deduping on id alone would
        // collapse same-id models from different providers and lose the key.
        const choiceKey = (m) => `${m.provider}/${m.id}`;
        const dedupe = (list) => [...new Map(list.map((m) => [choiceKey(m), m])).values()];
        const rosterModels = agentRoster
          .map((a) => {
            const modelId = asString(a.model);
            const provider = asString(a.provider);
            return modelId && provider ? { id: modelId, name: modelId, provider } : null;
          })
          .filter(Boolean);
        try {
          const result = await client.request("model.options", {});
          const providers = Array.isArray(result?.providers) ? result.providers : [];
          const activeProvider = asString(result?.provider);
          const models = providers.flatMap((entry) => {
            const slug = asString(entry?.slug);
            // The is_current provider is the one sessions actually run on;
            // prefer its full provider string (custom:9router) over the slug.
            const provider = entry?.is_current && activeProvider ? activeProvider : slug;
            if (!provider || !Array.isArray(entry?.models)) return [];
            return entry.models
              .map((m) => (typeof m === "string" ? { id: m, name: m, provider } : null))
              .filter(Boolean);
          });
          // Upstream catalogue first so real provider keys win; roster entries
          // only fill gaps (e.g. a combo the catalogue has not listed yet).
          return resOk(id, { models: dedupe([...models, ...rosterModels]) });
        } catch {
          return resOk(id, { models: dedupe(rosterModels) });
        }
      }

      case "skills.status": {
        await ensureRoster();
        const agentId = asString(p.agentId);
        const agent = agentId
          ? agentRoster.find((a) => a.id === agentId)
          : agentRoster.find((a) => a.id === defaultAgentId);
        const profile = agent ? asString(agent.profile) : "";
        const query = profile ? `?profile=${encodeURIComponent(profile)}` : "";
        try {
          const rows = await api("GET", `/api/skills${query}`);
          const skills = (Array.isArray(rows) ? rows : [])
            .map(toHermes3dSkillEntry)
            .filter(Boolean);
          const workspace = agent ? asString(agent.workspace) : "";
          return resOk(id, {
            workspaceDir: workspace,
            managedSkillsDir: workspace ? `${workspace.replace(/\/+$/, "")}/skills` : "",
            skills,
          });
        } catch (err) {
          return resErr(id, "hermes_agent.skills_status_failed", errorMessage(err));
        }
      }

      case "skills.update": {
        const skillKey = asString(p.skillKey) || asString(p.name);
        if (!skillKey) {
          return resErr(id, "hermes_agent.skill_update_failed", "skillKey is required.");
        }
        if (typeof p.apiKey === "string" && p.apiKey) {
          return resErr(
            id,
            "hermes_agent.skill_update_unsupported",
            "Saving per-skill API keys is not supported by hermes-agent through this bridge; set credentials in the profile .env instead.",
          );
        }
        if (typeof p.enabled !== "boolean") {
          return resErr(
            id,
            "hermes_agent.skill_update_failed",
            "skills.update requires `enabled` (or an apiKey) on this backend.",
          );
        }
        await ensureRoster();
        // Resolve the target profile from the selected agent when the caller
        // did not name one: the Skills UI toggles for the agent on screen,
        // and omitting profile would silently toggle the launch profile.
        const requestedAgentId = asString(p.agentId);
        const targetAgent = requestedAgentId
          ? (agentRoster.find((a) => a.id === requestedAgentId) ??
            agentRoster.find((a) => a.aliasProfile === requestedAgentId))
          : null;
        const profile =
          asString(p.profile) || (targetAgent ? asString(targetAgent.profile) : "");
        try {
          await api("PUT", "/api/skills/toggle", {
            name: skillKey,
            enabled: p.enabled,
            ...(profile ? { profile } : {}),
          });
          return resOk(id, { ok: true, skillKey, config: {} });
        } catch (err) {
          return resErr(id, "hermes_agent.skill_update_failed", errorMessage(err));
        }
      }

      case "skills.install": {
        return resErr(
          id,
          "hermes_agent.skill_install_unsupported",
          "Guided dependency installs (skills.install) have no hermes-agent equivalent; install the skill from the hub or with `hermes skills install`.",
        );
      }

      case "cron.list": {
        await ensureRoster();
        try {
          // Fetch per roster profile so every job keeps its owning agent;
          // the aggregate profile=all view loses that ownership. The launch
          // profile (roster profile "") is its own store upstream: when the
          // launch desk was alias-folded into a role profile (architect),
          // that role's own store is separate, so read the launch store
          // explicitly and tag its jobs to the alias desk; otherwise tag
          // them to the default agent.
          const seen = new Set();
          const listByAgent = {};
          for (const agent of agentRoster) {
            const profile = asString(agent.profile);
            if (!profile || seen.has(profile)) continue;
            seen.add(profile);
            const rows = await api(
              "GET",
              `/api/cron/jobs?profile=${encodeURIComponent(profile)}`,
            );
            listByAgent[agent.id] = Array.isArray(rows) ? rows : [];
          }
          if (!seen.has("")) {
            const launchOwner =
              agentRoster.find((a) => asString(a.aliasProfile)) ??
              agentRoster.find((a) => a.id === defaultAgentId) ??
              agentRoster[0];
            const rows = await api("GET", "/api/cron/jobs?profile=default");
            if (launchOwner) {
              listByAgent[launchOwner.id] = [
                ...(listByAgent[launchOwner.id] ?? []),
                ...(Array.isArray(rows) ? rows : []),
              ];
            }
          }
          return resOk(id, { jobs: mergeCronJobsByAgent(listByAgent) });
        } catch (err) {
          try {
            // Fallback for backends without the dashboard cron endpoints.
            const rpc = await client.request("cron.manage", { action: "list" });
            return resOk(id, { jobs: toHermes3dCronJobs(rpc?.jobs, defaultAgentId) });
          } catch {
            log(`[hermes-agent] cron list failed: ${errorMessage(err)}`);
            return resOk(id, { jobs: [] });
          }
        }
      }

      case "cron.add": {
        let body;
        try {
          body = toUpstreamCronCreate(p);
        } catch (err) {
          return resErr(id, "hermes_agent.cron_create_invalid", errorMessage(err));
        }
        const agentId = asString(p.agentId) || defaultAgentId;
        await ensureRoster();
        const agent = agentRoster.find((a) => a.id === agentId) ??
          agentRoster.find((a) => a.id === defaultAgentId);
        const profile = agent ? asString(agent.profile) : "";
        const query = profile ? `?profile=${encodeURIComponent(profile)}` : "";
        try {
          const created = await api("POST", `/api/cron/jobs${query}`, body);
          const job = toHermes3dCronJob(created, agent?.id ?? agentId);
          if (!job) {
            return resErr(
              id,
              "hermes_agent.cron_create_failed",
              "hermes-agent did not return the created cron job.",
            );
          }
          return resOk(id, job);
        } catch (err) {
          return resErr(id, "hermes_agent.cron_create_failed", errorMessage(err));
        }
      }

      case "cron.remove": {
        const jobId = asString(p.id) || asString(p.jobId);
        if (!jobId) {
          return resErr(id, "hermes_agent.cron_remove_failed", "Cron job id is required.");
        }
        await ensureRoster();
        const ownerProfile = cronOwnerProfileFor(p);
        const query = ownerProfile ? `?profile=${encodeURIComponent(ownerProfile)}` : "";
        try {
          await api("DELETE", `/api/cron/jobs/${encodeURIComponent(jobId)}${query}`);
          return resOk(id, { ok: true, removed: true });
        } catch (err) {
          if (err?.statusCode === 404) {
            return resOk(id, { ok: true, removed: false });
          }
          return resErr(id, "hermes_agent.cron_remove_failed", errorMessage(err));
        }
      }

      case "cron.run": {
        const jobId = asString(p.id) || asString(p.jobId);
        if (!jobId) {
          return resErr(id, "hermes_agent.cron_run_failed", "Cron job id is required.");
        }
        await ensureRoster();
        const ownerProfile = cronOwnerProfileFor(p);
        const query = ownerProfile ? `?profile=${encodeURIComponent(ownerProfile)}` : "";
        try {
          await api("POST", `/api/cron/jobs/${encodeURIComponent(jobId)}/trigger${query}`);
          return resOk(id, { ok: true, ran: true });
        } catch (err) {
          if (err?.statusCode === 404) {
            return resOk(id, { ok: false });
          }
          return resErr(id, "hermes_agent.cron_run_failed", errorMessage(err));
        }
      }

      case "exec.approvals.get": {
        // hermes-agent has no approvals-file store; report the launch
        // profile's real approvals mode from config instead of inventing a
        // per-agent file. Writes are refused below rather than faked.
        try {
          const config = asRecord(await api("GET", "/api/config")) ?? {};
          const mode = asString(asRecord(config.approvals)?.mode) || "manual";
          const security =
            mode === "off" ? "full" : mode === "smart" ? "allowlist" : "allowlist";
          return resOk(id, {
            path: "",
            exists: true,
            hash: configHashOf({ approvals: config.approvals ?? {} }),
            file: {
              version: 1,
              defaults: { security, ask: mode === "off" ? "off" : "on-miss", autoAllowSkills: true },
              agents: {},
            },
          });
        } catch (err) {
          return resErr(id, "hermes_agent.exec_approvals_read_failed", errorMessage(err));
        }
      }

      case "exec.approvals.set": {
        return resErr(
          id,
          "hermes_agent.exec_approvals_unsupported",
          "Per-agent exec approval policies are not supported by hermes-agent; approval behaviour is governed by the profile approvals.mode config.",
        );
      }

      case "exec.approval.resolve": {
        const requestId = asString(p.id);
        const decision = asString(p.decision, "deny");
        const pending = requestId ? pendingApprovals.get(requestId) : null;
        if (!requestId || !pending) {
          return resErr(
            id,
            "hermes_agent.approval_not_found",
            `Unknown or expired approval request: ${requestId || "(none)"}`,
          );
        }
        const choice =
          decision === "allow-once"
            ? "once"
            : decision === "allow-always"
              ? "always"
              : "deny";
        try {
          await client.request("approval.respond", {
            session_id: pending.runtimeId,
            request_id: requestId,
            choice,
          });
          pendingApprovals.delete(requestId);
          emitEvent("exec.approval.resolved", {
            id: requestId,
            decision,
            resolvedBy: "hermes3d",
            ts: Date.now(),
          });
          return resOk(id, { ok: true });
        } catch (err) {
          log(`[hermes-agent] approval.respond failed: ${errorMessage(err)}`);
          return resErr(id, "hermes_agent.approval_resolve_failed", errorMessage(err));
        }
      }

      // Kanban is built into hermes-agent — the board rides the same origin
      // and session token as the JSON-RPC gateway, so the office task board
      // reflects the real `hermes kanban` board with nothing to install.
      case "tasks.list": {
        try {
          const includeArchived = p.includeArchived === false ? "false" : "true";
          const board = await kanbanRequest({
            wsUrl: url,
            token,
            useLoopbackHost: client.usedLoopbackHost,
            method: "GET",
            path: `/board?include_archived=${includeArchived}`,
          });
          return resOk(id, { tasks: toHermes3dKanbanTasks(board) });
        } catch (err) {
          // A hidden/disabled kanban plugin or older backend is not an error
          // state for the office — the board just has no hermes tasks.
          log(`[hermes-agent] kanban board unavailable: ${errorMessage(err)}`);
          return resOk(id, { tasks: [] });
        }
      }

      case "tasks.update": {
        const rawId = asString(p.id);
        if (!rawId.startsWith(KANBAN_TASK_ID_PREFIX)) {
          return resErr(
            id,
            "hermes_agent.tasks_update_unsupported",
            "Only Hermes kanban tasks can be updated on this backend.",
          );
        }
        const taskId = rawId.slice(KANBAN_TASK_ID_PREFIX.length);
        try {
          const result = await kanbanRequest({
            wsUrl: url,
            token,
            useLoopbackHost: client.usedLoopbackHost,
            method: "PATCH",
            path: `/tasks/${encodeURIComponent(taskId)}`,
            body: toKanbanPatchBody(p),
          });
          const record = toHermes3dKanbanTaskRecord(result?.task);
          if (!record) {
            return resErr(
              id,
              "hermes_agent.tasks_update_failed",
              "hermes-agent did not return the updated task.",
            );
          }
          return resOk(id, record);
        } catch (err) {
          return resErr(id, "hermes_agent.tasks_update_failed", errorMessage(err));
        }
      }

      case "tasks.create": {
        const title = asString(p.title);
        if (!title) {
          return resErr(id, "hermes_agent.tasks_create_failed", "Task title is required.");
        }
        try {
          const result = await kanbanRequest({
            wsUrl: url,
            token,
            useLoopbackHost: client.usedLoopbackHost,
            method: "POST",
            path: "/tasks",
            body: {
              title,
              ...(typeof p.description === "string" && p.description
                ? { body: p.description }
                : {}),
              ...(asString(p.assignedAgentId) ? { assignee: asString(p.assignedAgentId) } : {}),
            },
          });
          const record = toHermes3dKanbanTaskRecord(result?.task);
          if (!record) {
            return resErr(
              id,
              "hermes_agent.tasks_create_failed",
              "hermes-agent did not return the created task.",
            );
          }
          if (p.status && p.status !== "inbox") {
            try {
              const patched = await kanbanRequest({
                wsUrl: url,
                token,
                useLoopbackHost: client.usedLoopbackHost,
                method: "PATCH",
                path: `/tasks/${encodeURIComponent(record.id.slice(KANBAN_TASK_ID_PREFIX.length))}`,
                body: toKanbanPatchBody({ status: p.status }),
              });
              return resOk(id, toHermes3dKanbanTaskRecord(patched?.task) ?? record);
            } catch {
              return resOk(id, record);
            }
          }
          return resOk(id, record);
        } catch (err) {
          return resErr(id, "hermes_agent.tasks_create_failed", errorMessage(err));
        }
      }

      case "tasks.delete": {
        const rawId = asString(p.id);
        if (!rawId.startsWith(KANBAN_TASK_ID_PREFIX)) {
          return resErr(
            id,
            "hermes_agent.tasks_delete_unsupported",
            "Only Hermes kanban tasks can be deleted on this backend.",
          );
        }
        const taskId = rawId.slice(KANBAN_TASK_ID_PREFIX.length);
        try {
          await kanbanRequest({
            wsUrl: url,
            token,
            useLoopbackHost: client.usedLoopbackHost,
            method: "DELETE",
            path: `/tasks/${encodeURIComponent(taskId)}`,
          });
          return resOk(id, { ok: true, removed: true });
        } catch (err) {
          if (err?.statusCode === 404) {
            return resOk(id, { ok: true, removed: false });
          }
          return resErr(id, "hermes_agent.tasks_delete_failed", errorMessage(err));
        }
      }

      case "sessions.usage": {
        await ensureRoster();
        try {
          const window = usageWindowFromRange(p);
          const merged = await fetchUsageAnalyticsAll(window.fetchDays);
          const analytics = filterAnalyticsByWindow(merged, window);
          const { sessions, totals } = usageRowsFromAnalytics(analytics, agentRoster);
          return resOk(id, { sessions, totals });
        } catch (err) {
          return resErr(id, "hermes_agent.sessions_usage_failed", errorMessage(err));
        }
      }

      case "usage.cost": {
        await ensureRoster();
        try {
          const window = usageWindowFromRange(p);
          const merged = await fetchUsageAnalyticsAll(window.fetchDays);
          const analytics = filterAnalyticsByWindow(merged, window);
          const { daily } = usageRowsFromAnalytics(analytics, agentRoster);
          return resOk(id, { daily });
        } catch (err) {
          return resErr(id, "hermes_agent.usage_cost_failed", errorMessage(err));
        }
      }

      default:
        log(`[hermes-agent] unhandled method: ${method}`);
        return resErr(
          id,
          "hermes_agent.method_not_implemented",
          `Method not implemented on this backend: ${method}`,
        );
    }
  };

  // --- virtual WebSocket surface -------------------------------------------

  upstream.send = (raw) => {
    let frame;
    try {
      frame = JSON.parse(String(raw ?? ""));
    } catch {
      return;
    }
    if (!frame || frame.type !== "req") return;

    const { id, method, params } = frame;
    const respond = (result) => emitFrame(result);

    if (method === "connect") {
      handleConnect(id).then(respond, (err) =>
        respond(resErr(id, "hermes_agent.connect_failed", errorMessage(err)))
      );
      return;
    }

    handleMethod(method, params, id).then(respond, (err) => {
      logError(`[hermes-agent] method "${method}" failed.`, err);
      respond(resErr(id, "hermes_agent.request_failed", errorMessage(err)));
    });
  };

  const stopOfficeSpeech = () => {
    officeSpeech?.close();
    officeSpeech = null;
  };

  upstream.close = (code, reason) => {
    closed = true;
    upstream.readyState = CLOSED;
    stopOfficeSpeech();
    client.close(code, reason);
  };

  upstream.terminate = () => {
    closed = true;
    upstream.readyState = CLOSED;
    stopOfficeSpeech();
    client.terminate();
  };

  client.on("ready", () => {
    upstream.readyState = OPEN;
    log(`[hermes-agent] JSON-RPC gateway ready at ${redactUrl(client.url)}`);
    upstream.emit("open");
  });

  client.on("close", (code, reason) => {
    closed = true;
    upstream.readyState = CLOSED;
    stopOfficeSpeech();
    upstream.emit("close", code, Buffer.from(String(reason ?? "")));
  });

  client.on("error", (err) => {
    upstream.emit("error", err);
  });

  client.connect();

  return upstream;
}

module.exports = {
  createHermesAgentUpstream,
  toHermes3dMessages,
  toHermes3dCronJobs,
  toHermes3dCronJobsFromRest,
  mergeCronJobsByAgent,
  toHermes3dCronJob,
  toUpstreamCronCreate,
  fromHermes3dSchedule,
  toHermes3dSchedule,
  toHermes3dSkillEntry,
  usageRowsFromAnalytics,
  mergeUsageAnalyticsByProfile,
  usageWindowFromRange,
  filterAnalyticsByWindow,
  usageDaysFromRange,
  configHashOf,
  parseRawJson,
  deepMerge,
  isLoopbackHostname,
  restSchemeForGatewayUrl,
  AGENT_FILE_NAMES,
  toHermes3dAgents,
  resolveDefaultAgentId,
  MAIN_SESSION_KEY,
  AGENT_ID,
};
