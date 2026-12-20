import { rmSync } from "node:fs";
import net from "node:net";
import { PassThrough } from "node:stream";

import { BunRuntime } from "@effect/platform-bun";
import { StdioServerTransport, serveStdio } from "@modelcontextprotocol/server/stdio";
import { Flock } from "@opencode/util/flock";
import {
  Array,
  Cause,
  type Config,
  ConfigProvider,
  Context,
  Deferred,
  Effect,
  Exit,
  FiberSet,
  Layer,
  Logger,
  Result,
  Runtime,
  Scope,
} from "effect";
import { FetchHttpClient } from "effect/http";

import { CodemagicClient } from "../codemagic/client.ts";
import { CodemagicSocket } from "../codemagic/socket.ts";
import { Codemagic } from "../codemagic/source.ts";
import { DecisionModel } from "../decision/decision-model.ts";
import { GitlabAuth } from "../gitlab/auth.ts";
import { GitlabClient } from "../gitlab/client.ts";
import { GitlabSocket } from "../gitlab/socket.ts";
import { Gitlab } from "../gitlab/source.ts";
import { LarkAuth } from "../lark/auth.ts";
import { LarkSocket } from "../lark/socket.ts";
import { Lark } from "../lark/source.ts";
import { Server } from "../server/server.ts";
import type { Watch } from "../server/tools.ts";
import type { Source } from "../source/contract.ts";
import { Registry } from "../source/registry.ts";
import { version } from "../version.ts";
import { Feeds } from "../watch/feeds.ts";
import { directories, ensureDirectory, lockPath, socketPath } from "./paths.ts";
import { encodeReply, type Hello, readHello, type Reply } from "./protocol.ts";

const RETIRE_AFTER = "1 second";
// A proxy that spawns the hub connects within its own 60-second connect timeout.
// A hub nobody connects to by then exits, for example when its proxy died first.
const STARTUP_GRACE = "60 seconds";

const isLive = (path: string) =>
  new Promise<boolean>((resolve) => {
    const probe = net.connect({ path });
    const done = (live: boolean) => {
      probe.destroy();
      resolve(live);
    };
    probe.once("connect", () => done(true));
    probe.once("error", () => done(false));
    probe.setTimeout(1_000, () => done(false));
  });

const listen = (entry: net.Server, path: string) =>
  new Promise<void>((resolve, reject) => {
    const onError = (error: Error) => reject(error);
    entry.once("error", onError);
    entry.listen(path, () => {
      entry.off("error", onError);
      resolve();
    });
  });

const bind = (entry: net.Server, runtime: string) =>
  Effect.gen(function* () {
    const path = socketPath(runtime);
    const owned = yield* Effect.promise(() =>
      Flock.withLock(
        "events-hub",
        async () => {
          if (await isLive(path)) return false;
          rmSync(path, { force: true });
          await listen(entry, path);
          return true;
        },
        {
          dir: lockPath(runtime),
          staleMs: 1_000,
          timeoutMs: 5_000,
          baseDelayMs: 10,
          maxDelayMs: 50,
        },
      ),
    );
    yield* Effect.logInfo(
      owned ? `listening at ${path} as pid ${process.pid}` : `another hub is listening at ${path}`,
    );
    return owned;
  });

export interface Interface {
  readonly done: Effect.Effect<void>;
}

export class Service extends Context.Service<Service, Interface>()("@events-mcp/Hub") {}

type Dependencies = Registry.Service | Feeds.Service | DecisionModel.Service;

interface HubState {
  opencode: number;
  retiring: boolean;
}

interface Hub {
  readonly entry: net.Server;
  readonly state: HubState;
  readonly sockets: Set<net.Socket>;
  readonly scope: Scope.Scope;
  readonly idle: Deferred.Deferred<void>;
  readonly watches: Map<string, Watch>;
}

const idleNow = (hub: Hub) => !hub.state.retiring && hub.sockets.size === 0;

// The read and the close run in one synchronous step so an arriving connection
// cannot slip between them. A short settle first gives a harness that disposed
// its negotiation probe time to open its real connection.
const retire = (hub: Hub) =>
  Effect.gen(function* () {
    yield* Effect.sleep(RETIRE_AFTER);
    const retired = yield* Effect.sync(() => {
      if (!idleNow(hub)) return false;
      hub.state.retiring = true;
      hub.entry.close();
      return true;
    });
    if (!retired) return;
    yield* Effect.logInfo("no connections, exiting");
    yield* Deferred.succeed(hub.idle, undefined);
  });

const evaluate = (hub: Hub) =>
  Effect.gen(function* () {
    if (!(yield* Effect.sync(() => idleNow(hub)))) return;
    yield* Effect.forkIn(hub.scope)(retire(hub));
  });

// A newer proxy retires an older hub unless an OpenCode session is connected.
// OpenCode never restarts a failed local server, so replacing the hub would end
// its watches for good. The close and the decision run in one synchronous step.
const decide = (hub: Hub, hello: Hello): Reply => {
  if (hub.state.retiring) return { status: "replaced" };
  if (Bun.semver.order(hello.version, version) > 0 && hub.state.opencode === 0) {
    hub.state.retiring = true;
    hub.entry.close();
    return { status: "replaced" };
  }
  if (hello.harness === "opencode") hub.state.opencode += 1;
  return { status: "accepted", version };
};

const connection = (socket: net.Socket, hub: Hub) => {
  return Effect.scoped(
    Effect.gen(function* () {
      const result = yield* Effect.result(readHello(socket));
      if (Result.isFailure(result)) {
        yield* Effect.logWarning(`closed before its harness arrived: ${result.failure}`);
        return;
      }
      const { frame: hello, rest } = result.success;
      yield* Effect.logInfo(`connection opened: ${hello.harness} ${hello.version}`);

      const reply = yield* Effect.sync(() => decide(hub, hello));
      socket.write(encodeReply(reply));
      if (reply.status === "replaced") {
        // The proxy waits for this socket to close before it finds the new hub.
        // Leaving it open, unref'd, closes it only as this process exits.
        hub.sockets.delete(socket);
        socket.unref();
        yield* Effect.logInfo(`replacing hub ${version} for ${hello.harness} ${hello.version}`);
        yield* Deferred.succeed(hub.idle, undefined);
        return yield* Effect.never;
      }
      if (hello.harness === "opencode") {
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => {
            hub.state.opencode -= 1;
          }),
        );
      }

      const input = new PassThrough();
      input.write(rest);
      socket.pipe(input);
      socket.once("close", () => input.end());

      const transport = new StdioServerTransport(input, socket);
      const closed = yield* Deferred.make<void>();
      const runSync = Effect.runSyncWith(yield* Effect.context<never>());
      const server = yield* Server.make({
        harness: hello.harness,
        scope: yield* Effect.scope,
        watches: hub.watches,
      });
      yield* Effect.acquireRelease(
        Effect.sync(() => {
          const handle = serveStdio(() => server, {
            legacy: "serve",
            transport,
            onerror: (error) => runSync(Effect.logError(error)),
          });
          const onclose = transport.onclose;
          transport.onclose = () => {
            onclose?.();
            Deferred.doneUnsafe(closed, Effect.void);
          };
          return handle;
        }),
        (handle) => Effect.promise(() => handle.close()),
      );
      yield* Deferred.await(closed);
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          if (hub.sockets.has(socket)) socket.destroy();
        }),
      ),
      Effect.onExit(() => Effect.logInfo("connection closed")),
    ),
  );
};

export const layer: Layer.Layer<Service, never, Dependencies> = Layer.effect(
  Service,
  Effect.gen(function* () {
    const paths = yield* directories;
    yield* Effect.sync(() => ensureDirectory(paths.runtime));

    const runConnection = yield* FiberSet.makeRuntime<Dependencies>();
    const state: HubState = { opencode: 0, retiring: false };
    const sockets = new Set<net.Socket>();
    const entry = yield* Effect.acquireRelease(
      Effect.sync(() => net.createServer()),
      (entry) =>
        Effect.sync(() => {
          state.retiring = true;
          // close() unlinks the socket. A replacement may already own the path.
          if (entry.listening) entry.close();
          for (const socket of sockets) socket.destroy();
        }),
    );
    const hub: Hub = {
      entry,
      state,
      sockets,
      scope: yield* Effect.scope,
      idle: yield* Deferred.make<void>(),
      watches: new Map(),
    };

    // Connections can arrive before bind returns.
    entry.on("connection", (socket) => {
      socket.on("error", () => socket.destroy());
      // A connection can still arrive after the listener closes. Nothing would serve
      // it, and left open it keeps this process alive while its proxy waits.
      if (state.retiring) {
        socket.destroy();
        return;
      }
      // Track sockets synchronously through the end of their connection scope.
      sockets.add(socket);
      runConnection(
        connection(socket, hub).pipe(
          Effect.ensuring(
            Effect.gen(function* () {
              sockets.delete(socket);
              yield* evaluate(hub);
            }),
          ),
        ),
      );
    });

    // The lock promise can still call listen until it settles.
    const owned = yield* Effect.uninterruptible(bind(entry, paths.runtime));
    if (!owned) return Service.of({ done: Effect.void });

    yield* Effect.forkIn(hub.scope)(
      Effect.sleep(STARTUP_GRACE).pipe(Effect.andThen(evaluate(hub))),
    );
    return Service.of({ done: Deferred.await(hub.idle) });
  }),
);

const LarkLayers = LarkSocket.layer.pipe(Layer.provideMerge(LarkAuth.layer));
const GitlabLayers = Layer.merge(GitlabSocket.layer, GitlabClient.layer).pipe(
  Layer.provideMerge(GitlabAuth.layer),
);
const CodemagicLayers = Layer.unwrap(
  Effect.map(CodemagicClient.token, (token) =>
    Layer.merge(CodemagicSocket.layer(token), CodemagicClient.layer(token)),
  ),
);

const configured = <A, R>(
  source: Effect.Effect<Source, never, A>,
  layer: Layer.Layer<A, Config.ConfigError, R>,
) =>
  Layer.build(layer).pipe(
    Effect.flatMap((context) => Effect.provide(source, context)),
    Effect.option,
  );

const RegistryLayer = Registry.layer(
  Effect.all([
    configured(Lark.source, LarkLayers),
    configured(Gitlab.source, GitlabLayers),
    configured(Codemagic.source, CodemagicLayers),
  ]).pipe(Effect.map(Array.getSomes)),
);
const CoreLayer = Layer.mergeAll(Feeds.layer, DecisionModel.layer, RegistryLayer).pipe(
  Layer.provide(FetchHttpClient.layer),
);

export const main = () => {
  const program = Effect.gen(function* () {
    const service = yield* Service;
    yield* service.done;
  }).pipe(
    Effect.provide(
      layer.pipe(
        Layer.provide(CoreLayer),
        Layer.provideMerge(
          ConfigProvider.layer(ConfigProvider.fromEnv({ preserveEmptyStrings: true })),
        ),
      ),
    ),
    Effect.provideService(Logger.LogToStderr, true),
    Effect.scoped,
  );

  BunRuntime.runMain(program, {
    teardown: (exit, onExit) =>
      Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)
        ? onExit(0)
        : Runtime.defaultTeardown(exit, onExit),
  });
};
