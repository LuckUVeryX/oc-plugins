import assert from "node:assert/strict";
import { fileURLToPath, pathToFileURL } from "node:url";

import { pipe } from "effect";
import * as Arr from "effect/Array";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Record from "effect/Record";
import * as Schema from "effect/Schema";
import * as String from "effect/String";

const { forEach } = Effect;

const ConsumerFailure = Schema.TaggedStruct("ConsumerFailure", { cause: Schema.Unknown });

/** @type {<A>(run: () => A | PromiseLike<A>) => Effect.Effect<A, typeof ConsumerFailure.Type>} */
const perform = (run) =>
  Effect.tryPromise({
    try: () => Promise.resolve(run()),
    catch: (cause) => ConsumerFailure.make({ cause }),
  });

const versions = Schema.Record(Schema.String, Schema.String);

const Manifest = Schema.Struct({
  name: Schema.String,
  bin: Schema.optionalKey(versions),
  dependencies: Schema.optionalKey(versions),
  optionalDependencies: Schema.optionalKey(versions),
  peerDependencies: Schema.optionalKey(versions),
  exports: Schema.optionalKey(
    Schema.Union([Schema.String, Schema.Record(Schema.String, Schema.Unknown)]),
  ),
});

const decodeExpected = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Struct({
      versions,
      packages: Schema.Array(Manifest),
    }),
  ),
);

const expected = await Effect.runPromise(
  perform(() => Bun.file(new URL("expected.json", import.meta.url)).text()).pipe(
    Effect.flatMap(decodeExpected),
  ),
);

const decodePackage = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Struct({
      name: Schema.optionalKey(Schema.String),
      version: Schema.optionalKey(Schema.String),
    }),
  ),
);

const decodeResponse = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Struct({
      jsonrpc: Schema.String,
      id: Schema.optionalKey(Schema.Unknown),
      result: Schema.optionalKey(
        Schema.Struct({
          events: Schema.Struct({ name: Schema.String }).pipe(Schema.Array, Schema.optionalKey),
        }),
      ),
    }),
  ),
);

const isMissing = Schema.is(Schema.Struct({ code: Schema.Literal("ENOENT") }));

/** @type {Map<string, string>} */
const resolved = new Map();

/**
 * @param {URL} file
 * @returns {Effect.Effect<Option.Option<string>, typeof ConsumerFailure.Type>}
 */
const readText = (file) =>
  perform(() => Bun.file(file).text()).pipe(
    Effect.asSome,
    Effect.catchIf(
      ({ cause }) => isMissing(cause),
      () => Effect.succeedNone,
    ),
  );

/** @param {URL} directory */
const physical = (directory) =>
  perform(() => Bun.$`/bin/pwd -P`.cwd(fileURLToPath(directory)).text()).pipe(
    Effect.map(String.trimEnd),
  );

const ascend = Effect.fnUntraced(
  function* walk(
    /** @type {URL} */
    start,
    /** @type {string} */
    missing,
    /** @type {(directory: URL) => Effect.Effect<Option.Option<string>, typeof ConsumerFailure.Type | Schema.SchemaError>} */
    find,
  ) {
    let directory = start;

    while (true) {
      const found = yield* find(directory);

      if (Option.isSome(found)) {
        return found.value;
      }

      const parent = new URL("..", directory);
      assert.notEqual(parent.href, directory.href, missing);
      directory = parent;
    }
  },
);

/**
 * @param {string} from
 * @param {string} name
 * @param {string} entry
 */
const dependency = (from, name, entry) =>
  ascend(
    new URL(".", import.meta.resolve(entry, pathToFileURL(from).href)),
    `${name}: package manifest not found`,
    (directory) =>
      Effect.gen(function* check() {
        const text = yield* readText(new URL("package.json", directory));

        if (Option.isNone(text)) {
          return Option.none();
        }

        const manifest = yield* decodePackage(text.value);

        if (manifest.name !== name) {
          return Option.none();
        }

        assert.equal(manifest.version, expected.versions[name], `${name}: installed version`);
        const location = yield* physical(directory);
        assert.ok(
          String.startsWith(`${process.cwd()}/`)(location),
          `${name}: resolved outside consumer`,
        );
        assert.equal(location, resolved.get(name) ?? location, `${name}: duplicate family`);
        resolved.set(name, location);

        return Option.some(location);
      }),
  );

/**
 * @param {string} from
 * @param {string} name
 */
const installed = (from, name) =>
  ascend(new URL(".", pathToFileURL(from)), `${name}: package not installed`, (directory) => {
    const candidate = new URL(`node_modules/${name}/package.json`, directory);

    return Effect.map(
      readText(candidate),
      Option.map(() => fileURLToPath(candidate)),
    );
  }).pipe(Effect.flatMap((file) => dependency(from, name, file)));

const catalog = [
  "lark.im.message.receive_v1",
  "gitlab.ciPipelineStatusesUpdated",
  "gitlab.noteable.notes_changed",
  "codemagic.buildStatusUpdated",
];

const verifyExecutable = Effect.fnUntraced(
  function* checkExecutable(
    /** @type {string} */
    name,
  ) {
    const env = {
      ...process.env,
      EVENTS_MCP_HUB_DIR: `${process.cwd()}/hub`,
      LARK_APP_ID: "cli_0000000000000001",
      LARK_APP_SECRET: "offline",
      GITLAB_HOST: "gitlab.invalid",
      GITLAB_TOKEN: "offline",
      CODEMAGIC_TOKEN: "offline",
    };

    const hubLog = Bun.file(`${env.EVENTS_MCP_HUB_DIR}/state/hub.log`);

    const start = () => {
      const signal = AbortSignal.timeout(10_000);

      const child = Bun.spawn([process.execPath, `node_modules/.bin/${name}`, "opencode"], {
        cwd: process.cwd(),
        stdin: "pipe",
        stdout: "pipe",
        stderr: "pipe",
        signal,
        env,
      });

      return { child, signal, stderr: new Response(child.stderr).text() };
    };

    const stop = Effect.fnUntraced(function* stopExecutable(
      /** @type {ReturnType<typeof start>} */
      { child, signal, stderr },
      /** @type {string} */
      when,
    ) {
      yield* perform(() => child.stdin.end());
      const exited = yield* perform(() => child.exited);
      assert.ok(!signal.aborted, `${name}: executable did not stop ${when}`);
      const diagnostics = yield* perform(() => stderr);
      assert.equal(exited, 0, `${name}: executable exited ${exited} ${when}\n${diagnostics}`);
      const log = yield* perform(() => hubLog.text());
      assert.ok(!String.includes("[ws]")(log), `${name}: idle server started the SDK ${when}`);

      return log;
    });

    const running = start();

    const request = yield* Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown))({
      jsonrpc: "2.0",
      id: 2,
      method: "events/list",
      params: {
        _meta: {
          "io.modelcontextprotocol/protocolVersion": "2026-07-28",
          "io.modelcontextprotocol/clientInfo": { name: "install-test", version: "0.0.0" },
          "io.modelcontextprotocol/clientCapabilities": {},
        },
      },
    });

    yield* perform(() => running.child.stdin.write(`${request}\n`));
    yield* perform(() => running.child.stdin.flush());
    const decoder = new TextDecoder();
    let text = "";

    const reader = running.child.stdout.getReader();

    while (!String.includes('"id":2')(text) || !String.endsWith("\n")(text)) {
      const chunk = yield* perform(() => reader.read());

      if (chunk.done) {
        const diagnostics = yield* perform(() => running.stderr);

        assert.fail(`${name}: closed before catalog response\n${text}\n${diagnostics}`);
      }

      text += decoder.decode(chunk.value, { stream: true });
    }

    reader.releaseLock();

    const responses = yield* forEach(
      String.split(String.trim(text), "\n"),
      (line) => decodeResponse(line),
      { concurrency: 1 },
    );

    assert.ok(
      pipe(
        responses,
        Arr.every((response) => response.jsonrpc === "2.0"),
      ),
      `${name}: non-MCP stdout`,
    );

    const events =
      Option.getOrUndefined(Arr.findFirst(responses, (response) => response.id === 2))?.result
        ?.events ?? [];

    assert.equal(events.length, 20);

    const names = pipe(
      events,
      Arr.map((event) => event.name),
    );

    for (const event of catalog) {
      assert.ok(Arr.contains(names, event), `${name}: missing ${event}`);
    }

    const log = yield* stop(running, "after stdin EOF");
    assert.ok(
      String.includes("connection opened: opencode")(log),
      `${name}: missing hub connection`,
    );

    yield* stop(start(), "when stdin was already closed");
  },
);

/**
 * @param {string} sessionID
 * @param {number} input
 */
const finished = (sessionID, input) => [
  {
    type: "session.step.ended",
    data: { sessionID, tokens: { input, output: 0, cache: { read: 0, write: 0 } } },
  },
  { type: "session.execution.succeeded", data: { sessionID } },
];

/** @typedef {(host: unknown) => import("effect").Effect.Effect<void, never, import("effect").Scope.Scope>} PluginEffect */
const callable = Schema.instanceOf(Function);

/**
 * @param {unknown} value
 * @returns {value is PluginEffect}
 */
const isPluginEffect = (value) => Schema.is(callable)(value);

const decodePlugin = Schema.decodeUnknownEffect(
  Schema.Struct({
    default: Schema.Struct({ id: Schema.String, effect: Schema.declare(isPluginEffect) }),
  }),
);

/**
 * @param {unknown} value
 * @returns {value is { Effect: Pick<typeof import("effect").Effect, "runPromise" | "scoped" | "gen" | "provide" | "succeed" | "sync">, Stream: Pick<typeof import("effect").Stream, "fromIterable"> }}
 */
const isRuntime = (value) =>
  Schema.is(
    Schema.Struct({
      Effect: Schema.Struct({
        runPromise: callable,
        scoped: callable,
        gen: callable,
        provide: callable,
        succeed: callable,
        sync: callable,
      }),
      Stream: Schema.Struct({ fromIterable: callable }),
    }),
  )(value);

/**
 * @param {unknown} value
 * @returns {value is { TestClock: Pick<typeof import("effect/testing").TestClock, "adjust" | "layer"> }}
 */
const isTesting = (value) =>
  Schema.is(
    Schema.Struct({
      TestClock: Schema.Struct({ adjust: callable, layer: callable }),
    }),
  )(value);

const verifyPackage = Effect.fnUntraced(
  function* checkPackage(
    /** @type {typeof Manifest.Type} */
    manifest,
  ) {
    if (manifest.bin !== undefined) {
      const entry = fileURLToPath(import.meta.resolve(`${manifest.name}/package.json`));

      yield* forEach(
        pipe(
          [manifest.dependencies, manifest.peerDependencies, manifest.optionalDependencies],
          Arr.flatMap((deps) => Record.keys(deps ?? {})),
        ),
        (name) => installed(entry, name),
        { concurrency: 1, discard: true },
      );

      yield* forEach(Record.keys(manifest.bin), verifyExecutable, {
        concurrency: "unbounded",
        discard: true,
      });

      yield* Console.log(`${manifest.name}: installed executable exits cleanly on stdin EOF`);

      return;
    }

    assert.ok(manifest.exports !== undefined);
    assert.ok(manifest.peerDependencies !== undefined);

    const exports = Schema.is(Schema.String)(manifest.exports)
      ? { ".": manifest.exports }
      : manifest.exports;

    if (Record.has(exports, "./tui") && !Record.has(exports, ".")) {
      const entry = fileURLToPath(import.meta.resolve(`${manifest.name}/tui`));
      const location = Bun.resolveSync(entry, process.cwd());
      assert.ok(String.startsWith(`${process.cwd()}/`)(location));

      yield* forEach(Record.keys(manifest.peerDependencies), (name) => installed(entry, name), {
        concurrency: 1,
        discard: true,
      });

      yield* Console.log(
        `${manifest.name}: installed TUI entrypoint and peer dependencies resolve`,
      );

      return;
    }

    /** @type {unknown} */
    const module = yield* perform(() => import(manifest.name));
    const { default: plugin } = yield* decodePlugin(module);
    const entry = fileURLToPath(import.meta.resolve(manifest.name));
    assert.equal(plugin.id, manifest.name);
    yield* dependency(entry, "effect", "effect");
    yield* dependency(entry, "@opencode/plugin", "@opencode/plugin/effect");

    const sdk = import.meta.resolve("@opencode/plugin/effect");
    /** @type {unknown} */
    const runtime = yield* perform(() => import(import.meta.resolve("effect", sdk)));
    /** @type {unknown} */
    const testing = yield* perform(() => import(import.meta.resolve("effect/testing", sdk)));
    assert.ok(isRuntime(runtime));
    assert.ok(isTesting(testing));
    const { Effect: HostEffect, Stream } = runtime;
    const { TestClock } = testing;

    if (Record.has(manifest.peerDependencies, "@opencode/schema")) {
      yield* dependency(entry, "@opencode/schema", "@opencode/schema/session");
    }

    yield* forEach(
      Record.keys(exports),
      (subpath) =>
        perform(
          () => import(subpath === "." ? manifest.name : manifest.name + String.slice(1)(subpath)),
        ),
      { concurrency: "unbounded", discard: true },
    );

    if (manifest.name === "oc-idle") {
      /** @type {string[]} */
      const compacted = [];
      yield* perform(() =>
        HostEffect.runPromise(
          HostEffect.scoped(
            HostEffect.gen(function* verifyIdle() {
              yield* plugin.effect({
                options: { idleMinutes: 1, minTokens: 10 },
                event: {
                  subscribe: () =>
                    Stream.fromIterable([
                      ...finished("ses_cancelled", 11),
                      { type: "session.execution.started", data: { sessionID: "ses_cancelled" } },
                      ...finished("ses_equal", 10),
                      ...finished("ses_child", 11),
                      ...finished("ses_large", 11),
                    ]),
                },
                session: {
                  get: ({ sessionID = "" }) =>
                    HostEffect.succeed({
                      parentID: sessionID === "ses_child" ? "ses_parent" : undefined,
                    }),
                  compact: ({ sessionID = "" }) => HostEffect.sync(() => compacted.push(sessionID)),
                },
              });
              yield* TestClock.adjust("1 minute");
              assert.deepEqual(compacted, ["ses_large"]);
            }),
          ).pipe(HostEffect.provide(TestClock.layer())),
        ),
      );
      yield* Console.log(
        "idle timer, cancellation, token threshold, and root-session filter passed",
      );
    }
  },
);

await forEach(expected.packages, verifyPackage, {
  concurrency: "unbounded",
  discard: true,
}).pipe(
  Effect.andThen(
    Console.log("public exports, package contracts, and one compatible dependency family passed"),
  ),
  Effect.runPromise,
);
