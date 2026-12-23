#!/usr/bin/env bun

import * as BunFileSystem from "@effect/platform-bun/BunFileSystem";
import * as BunPath from "@effect/platform-bun/BunPath";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { pipe } from "effect";
import * as Arr from "effect/Array";
import type * as Cause from "effect/Cause";
import * as Config from "effect/Config";
import * as Console from "effect/Console";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Record from "effect/Record";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as Str from "effect/String";

import { runToken } from "./target.ts";

class VerificationError extends Schema.TaggedError<
  VerificationError,
  { readonly brand: unique symbol }
>()("VerifyEvents.Client", {
  message: Schema.String,
  cause: Schema.optional(Schema.Unknown),
}) {}

const failure = (message: string) => VerificationError.make({ message });

const failed = (cause: unknown) => VerificationError.make({ message: String(cause), cause });

const setting = (name: string) => Config.String(name).pipe(Config.withDefault(""));

const evidence = setting("VERIFY_EVIDENCE");

const projectPath = Config.NonEmptyString("VERIFY_GITLAB_PROJECT");

const names = Schema.Array(Schema.Struct({ name: Schema.String }));

const eventList = Schema.toStandardSchemaV1(Schema.Struct({ events: names }));

const toolList = Schema.toStandardSchemaV1(Schema.Struct({ tools: names }));

const toolResult = Schema.toStandardSchemaV1(
  Schema.Struct({
    content: Schema.Array(Schema.Struct({ text: Schema.optional(Schema.String) })),
    isError: Schema.optional(Schema.Boolean),
  }),
);

const parseToolBody = Schema.decodeEffect(
  Schema.fromJsonString(
    Schema.Struct({
      message: Schema.optional(Schema.String),
      id: Schema.optional(Schema.Unknown),
      username: Schema.optional(Schema.String),
      state: Schema.optional(Schema.Unknown),
      path_with_namespace: Schema.optional(Schema.String),
      default_branch: Schema.optional(Schema.Unknown),
      chat_mode: Schema.optional(Schema.String),
    }),
  ),
);

const pipeline = Schema.StructWithRest(
  Schema.Struct({ id: Schema.Union([Schema.Finite, Schema.String]) }),
  [Schema.JsonObject],
);

const parseTrigger = Schema.decodeEffect(Schema.fromJsonString(pipeline));

const NotificationType = Schema.Literals(["active", "heartbeat", "event", "error", "terminated"]);

const NotificationParams = Schema.Struct({
  _meta: Schema.optional(Schema.JsonObject),
  eventId: Schema.optional(Schema.Unknown),
  name: Schema.optional(Schema.Unknown),
  timestamp: Schema.optional(Schema.Unknown),
  data: Schema.optional(pipeline),
});

interface Notification {
  readonly type: typeof NotificationType.Type;
  readonly at: string;
  readonly params: typeof NotificationParams.Type;
  readonly subscriptionId: unknown;
}

const childEnv = Effect.gen(function* childEnv() {
  const host = yield* Config.NonEmptyString("VERIFY_GITLAB_HOST");

  const gitlabToken = yield* runToken;
  const larkAppId = yield* setting("VERIFY_LARK_APP_ID");
  const larkAppSecret = yield* setting("VERIFY_LARK_APP_SECRET");

  const overrides = pipe(
    { GITLAB_TOKEN: gitlabToken, LARK_APP_ID: larkAppId, LARK_APP_SECRET: larkAppSecret },
    Record.filter(Str.isNonEmpty),
  );

  return {
    ...Bun.env,
    EVENTS_MCP_HUB_DIR: yield* setting("EVENTS_MCP_HUB_DIR"),
    GITLAB_HOST: host,
    ...overrides,
  };
});

const pretty = Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown, { space: 2 }));

const print = (value: unknown) => pretty(value).pipe(Effect.flatMap(Console.log));

const write = Effect.fn("VerifyEvents.write")(function* write(name: string, value: unknown) {
  const dir = yield* evidence;

  if (dir === "") {
    return yield* Console.log(`(no VERIFY_EVIDENCE; ${name} not saved)`);
  }

  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;

  return yield* fs.writeFileString(path.join(dir, name), `${yield* pretty(value)}\n`);
});

const connect = Effect.fn("VerifyEvents.connect")(function* connect(tag: string) {
  const path = yield* Path.Path;
  const cwd = path.join(import.meta.dirname, "../../../..");

  const transport = new StdioClientTransport({
    command: "bun",
    args: [path.join(cwd, "packages/events-mcp/src/main.ts"), "opencode"],
    cwd,
    env: yield* childEnv,
    stderr: "pipe",
  });

  const dir = yield* evidence;

  if (dir !== "") {
    const fs = yield* FileSystem.FileSystem;
    const chunks = yield* Queue.unbounded<Uint8Array, Cause.Done>();

    const writer = yield* Stream.fromQueue(chunks).pipe(
      Stream.run(fs.sink(path.join(dir, `${tag}-stderr.log`), { flag: "a" })),
      Effect.forkScoped,
    );

    yield* Effect.addFinalizer(() =>
      Queue.end(chunks).pipe(Effect.andThen(Fiber.join(writer)), Effect.orDie),
    );
    transport.stderr?.on("data", (chunk: Uint8Array) => {
      Queue.offerUnsafe(chunks, chunk);
    });
  }

  const client = new Client(
    { name: `verify-${tag}`, version: "0" },
    { versionNegotiation: { mode: "auto" } },
  );

  yield* Effect.addFinalizer(() => Effect.promise(() => client.close()));
  yield* Effect.tryPromise({ try: () => client.connect(transport), catch: failed });

  const listEvents = Effect.tryPromise({
    try: () =>
      client.request({ method: "events/list", params: {} }, eventList, { timeout: 60_000 }),
    catch: failed,
  });

  return { client, listEvents };
});

const countPrefix = (events: readonly string[], prefix: string) =>
  pipe(events, Arr.filter(Str.startsWith(prefix))).length;

const list = Effect.gen(function* list() {
  const { client, listEvents } = yield* connect("list");
  const { events } = yield* listEvents;

  const { tools } = yield* Effect.tryPromise({
    try: () => client.request({ method: "tools/list", params: {} }, toolList, { timeout: 60_000 }),
    catch: failed,
  });

  const record = {
    protocol: client.getNegotiatedProtocolVersion(),
    events: pipe(
      events,
      Arr.map((event) => event.name),
    ),
    tools: pipe(
      tools,
      Arr.map((item) => item.name),
    ),
  };

  yield* write("opencode-list.json", record);
  yield* print({
    protocol: record.protocol,
    events: record.events.length,
    lark: countPrefix(record.events, "lark."),
    gitlab: countPrefix(record.events, "gitlab."),
    codemagic: countPrefix(record.events, "codemagic."),
    tools: record.tools,
  });

  if (record.events.length !== 20) {
    return yield* failure(`expected 20 events, got ${record.events.length}`);
  }

  return yield* Effect.void;
});

const readTools = Effect.gen(function* readTools() {
  const { client } = yield* connect("read-tools");

  const get = Effect.fn("VerifyEvents.get")(function* get(resource: string, name: string) {
    const response = yield* Effect.tryPromise({
      try: () =>
        client.request(
          { method: "tools/call", params: { name, arguments: { path: resource } } },
          toolResult,
          { timeout: 60_000 },
        ),
      catch: failed,
    });

    const text = response.content[0]?.text ?? "null";
    const body = yield* parseToolBody(text);

    if (response.isError === true) {
      return yield* failure(`${name}: ${body.message ?? text}`);
    }

    return body;
  });

  const user = yield* get("/user", "gitlab_get");
  const project = yield* projectPath;
  const info = yield* get(`/projects/${encodeURIComponent(project)}`, "gitlab_get");
  const chatId = yield* setting("VERIFY_LARK_CHAT_ID");

  const chat =
    chatId === "" ? null : yield* get(`/im/v1/chats/${encodeURIComponent(chatId)}`, "lark_get");

  const record = {
    user: { id: user.id, username: user.username, state: user.state },
    project: {
      id: info.id,
      path_with_namespace: info.path_with_namespace,
      default_branch: info.default_branch,
    },
    lark: chat === null ? null : { chat_mode: chat.chat_mode },
  };

  yield* write("read-tools.json", record);
  yield* print(record);

  if ((record.user.username ?? "") === "") {
    return yield* failure("gitlab_get /user returned no username");
  }

  if (Str.toLowerCase(record.project.path_with_namespace ?? "") !== Str.toLowerCase(project)) {
    return yield* failure(`project read returned ${record.project.path_with_namespace}`);
  }

  if (record.lark !== null && record.lark.chat_mode !== "p2p") {
    return yield* failure(`lark_get read a ${record.lark.chat_mode} chat; expected p2p`);
  }

  return yield* Effect.void;
});

const trigger = Effect.gen(function* trigger() {
  const path = yield* Path.Path;

  const result = yield* Effect.try({
    try: () =>
      Bun.spawnSync(["bun", path.join(import.meta.dirname, "target.ts"), "trigger"], {
        stdout: "pipe",
        stderr: "pipe",
      }),
    catch: failed,
  });

  const out = result.stdout.toString();

  if (result.exitCode !== 0) {
    const message = Str.trim(result.stderr.toString());

    return yield* failure(`trigger failed: ${message === "" ? Str.trim(out) : message}`);
  }

  return yield* parseTrigger(out);
});

const watch = Effect.fn("VerifyEvents.watch")(function* watch(
  seconds: number,
  shouldTrigger: boolean,
) {
  const { client } = yield* connect("watch");
  const project = yield* projectPath;
  const timeout = seconds * 1000;
  const notifications: Notification[] = [];
  const params = Schema.toStandardSchemaV1(NotificationParams);

  for (const type of NotificationType.literals) {
    client.setNotificationHandler(`notifications/events/${type}`, { params }, (value) => {
      notifications.push({
        type,
        at: DateTime.formatIso(DateTime.nowUnsafe()),
        params: value,
        subscriptionId: value._meta?.["io.modelcontextprotocol/subscriptionId"],
      });
    });
  }

  const armedAt = yield* DateTime.now.pipe(Effect.map(DateTime.formatIso));

  const request = yield* Effect.tryPromise({
    try: (signal) =>
      client.request(
        {
          method: "events/stream",
          params: {
            name: "gitlab.ciPipelineStatusesUpdated",
            arguments: { target: project },
          },
        },
        Schema.toStandardSchemaV1(Schema.Unknown),
        { signal, timeout },
      ),
    catch: failed,
  }).pipe(Effect.forkScoped);

  const waitFor = (
    type: Notification["type"],
    limit: number,
    matches: (item: Notification) => boolean,
  ) =>
    Effect.suspend(() =>
      Effect.fromOption(
        Arr.findFirst(notifications, (item) => item.type === type && matches(item)),
      ),
    ).pipe(
      Effect.retry(Schedule.spaced(100)),
      Effect.timeout(limit),
      Effect.mapError((cause) =>
        VerificationError.make({
          message: `no ${type} within ${Math.round(limit / 1000)}s`,
          cause,
        }),
      ),
    );

  const { subscriptionId } = yield* waitFor("active", 60_000, () => true);
  const armed = { armedAt, subscriptionId, project };
  yield* write("opencode-armed.json", armed);
  yield* print({ armed });

  const started = shouldTrigger ? yield* trigger : null;

  if (started !== null) {
    yield* write("opencode-trigger.json", started);
    yield* print({ triggered: started });
  }

  const suffix = started === null ? "" : `/${started.id}`;

  const event = yield* waitFor(
    "event",
    timeout,
    (item) =>
      item.subscriptionId === subscriptionId && Str.endsWith(suffix)(String(item.params.data?.id)),
  );

  const receivedAt = yield* DateTime.now.pipe(Effect.map(DateTime.formatIso));

  const record = {
    project,
    subscriptionId,
    armedAt,
    triggered: started,
    receivedAt,
    event: {
      eventId: event.params.eventId,
      name: event.params.name,
      timestamp: event.params.timestamp,
      data: event.params.data,
    },
    notifications: pipe(
      notifications,
      Arr.map((item) => ({ type: item.type, at: item.at })),
    ),
  };

  yield* write("opencode-wake.json", record);
  yield* print(record);
  yield* Fiber.interrupt(request);
  yield* Effect.sleep(500);
});

const captures = (pattern: RegExp, text: string) =>
  pipe(
    [...Str.matchAll(pattern)(text)],
    Arr.map((match) => match.groups?.["value"] ?? ""),
  );

const pidOf = (text: string) => captures(/listening at .* as pid (?<value>\d+)/gu, text);

const connectionIds = (text: string, state: "opened" | "closed") =>
  captures(new RegExp(String.raw`\(#(?<value>\d+)\): connection ${state}`, "gu"), text);

const hub = Effect.fn("VerifyEvents.hub")(function* hub(count: number) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const hubDir = yield* setting("EVENTS_MCP_HUB_DIR");
  const logPath = path.join(hubDir, "state", "hub.log");
  const previousLog = yield* fs.readFileString(logPath).pipe(Effect.orElseSucceed(() => ""));

  const clients = yield* Effect.all(
    Arr.makeBy(count, (index) => connect(`hub-${index + 1}`)),
    { concurrency: "unbounded" },
  );

  const sessions = yield* Effect.all(
    pipe(
      clients,
      Arr.map((entry, index) =>
        entry.listEvents.pipe(
          Effect.map((events) => ({ session: index + 1, events: events.events.length })),
        ),
      ),
    ),
    { concurrency: 1 },
  );

  yield* Effect.sleep(1000);
  const log = yield* fs.readFileString(logPath);
  const tail = Str.slice(previousLog.length)(log);
  const listening = pidOf(tail);
  const reused = listening.length === 0;
  const pids = Arr.dedupe(reused ? Arr.takeRight(pidOf(log), 1) : listening);
  const openedIds = connectionIds(tail, "opened");
  const closedIds = new Set(connectionIds(tail, "closed"));

  const open = pipe(
    openedIds,
    Arr.filter((id) => !closedIds.has(id)),
  );

  const record = {
    hubDir,
    sessions,
    hubPids: pids,
    reusedHub: reused,
    opened: openedIds.length,
    concurrent: open.length,
    openConnections: open,
    logPath,
  };

  yield* write("shared-hub.json", record);
  yield* print(record);

  if (pids.length !== 1) {
    return yield* failure(`expected one hub pid, saw ${Arr.join(pids, ", ")}`);
  }

  if (record.concurrent < count) {
    return yield* failure(`expected ${count} sessions open at once, saw ${record.concurrent}`);
  }

  if (
    pipe(
      sessions,
      Arr.some((session) => session.events !== 20),
    )
  ) {
    return yield* failure("a session did not list 20 events");
  }

  return yield* Effect.void;
});

const flag = (name: string, fallback: number) => {
  const index = process.argv.indexOf(`--${name}`);

  return index === -1 ? fallback : Number(process.argv[index + 1]);
};

const main = Effect.gen(function* main() {
  const dir = yield* evidence;

  if (dir !== "") {
    const fs = yield* FileSystem.FileSystem;
    yield* fs.makeDirectory(dir, { recursive: true });
  }

  const mode = process.argv[2] ?? "list";

  if (mode === "list") {
    yield* list;
  } else if (mode === "read-tools") {
    yield* readTools;
  } else if (mode === "watch") {
    yield* watch(flag("timeout", 900), process.argv.includes("--trigger"));
  } else if (mode === "hub") {
    yield* hub(flag("sessions", 2));
  } else {
    yield* Console.error(
      "usage: mcp-client.ts list | read-tools | watch [--timeout SECONDS] [--trigger] | hub [--sessions N]",
    );
    process.exitCode = 2;
  }
});

const platform = Layer.merge(BunFileSystem.layer, BunPath.layer);

await main.pipe(Effect.scoped, Effect.provide(platform), Effect.runPromise);
