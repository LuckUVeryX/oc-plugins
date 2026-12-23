import net from "node:net";

import * as BunRuntime from "@effect/platform-bun/BunRuntime";
import { StdioServerTransport, serveStdio } from "@modelcontextprotocol/server/stdio";
import { Flock } from "@opencode/util/flock";
import * as Array from "effect/Array";
import * as Cause from "effect/Cause";
import type * as Config from "effect/Config";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FiberSet from "effect/FiberSet";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as Result from "effect/Result";
import * as Runtime from "effect/Runtime";
import type * as Scope from "effect/Scope";

import { CodemagicClient } from "../codemagic/client.ts";
import { CodemagicSocket } from "../codemagic/socket.ts";
import { Codemagic } from "../codemagic/source.ts";
import * as DecisionModel from "../decision/decision-model.ts";
import { GitlabAuth } from "../gitlab/auth.ts";
import { GitlabClient } from "../gitlab/client.ts";
import * as GitlabSocket from "../gitlab/socket.ts";
import { Gitlab } from "../gitlab/source.ts";
import { LarkAuth } from "../lark/auth.ts";
import { LarkSocket } from "../lark/socket.ts";
import { Lark } from "../lark/source.ts";
import { Server } from "../server/server.ts";
import type { Watch } from "../server/tools.ts";
import type { Source } from "../source/contract.ts";
import * as Registry from "../source/registry.ts";
import { version } from "../version.ts";
import * as Feeds from "../watch/feeds.ts";
import { hubPaths } from "./paths.ts";
import type { HubPaths } from "./paths.ts";
import { encodeReply, readHello } from "./protocol.ts";
import type { Hello, Reply } from "./protocol.ts";

const RETIRE_AFTER = "1 second";

const STARTUP_GRACE = "60 seconds";

const isLive = (path: string) =>
  Effect.callback<boolean>((resume) => {
    const probe = net.connect({ path });

    const done = (live: boolean) => {
      probe.destroy();
      resume(Effect.succeed(live));
    };

    probe.once("connect", () => {
      done(true);
    });
    probe.once("error", () => {
      done(false);
    });
    probe.setTimeout(1000, () => {
      done(false);
    });

    return Effect.sync(() => probe.destroy());
  });

const listen = (entry: net.Server, path: string) =>
  Effect.callback<undefined, Error>((resume) => {
    const onError = (error: Error) => {
      resume(Effect.fail(error));
    };

    entry.once("error", onError);
    entry.listen(path, () => {
      entry.off("error", onError);
      resume(Effect.undefined);
    });
  });

const bind = Effect.fnUntraced(
  function* bind(entry: net.Server, paths: HubPaths) {
    const { socket: path } = paths;
    yield* Effect.acquireRelease(
      Effect.promise(() =>
        Flock.acquire("events-hub", {
          dir: paths.locks,
          staleMs: 1000,
          timeoutMs: 5000,
          baseDelayMs: 10,
          maxDelayMs: 50,
        }),
      ),
      (lease) => Effect.promise(() => lease.release()),
    );

    if (yield* isLive(path)) {
      yield* Effect.logInfo(`another hub is listening at ${path}`);

      return false;
    }

    yield* paths.removeSocket;
    yield* listen(entry, path);
    yield* Effect.logInfo(`listening at ${path} as pid ${process.pid}`);

    return true;
  },
  Effect.scoped,
  Effect.orDie,
);

export interface Interface {
  readonly done: Effect.Effect<void>;
}

export class Service extends Context.Service<Service, Interface>()(
  "@luckuveryx/events-mcp/hub/serve/Service",
) {}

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
  readonly idle: Deferred.Deferred<undefined>;
  readonly watches: Map<string, Watch>;
}

const idleNow = (hub: Hub) => !hub.state.retiring && hub.sockets.size === 0;

const retire = Effect.fnUntraced(function* retire(hub: Hub) {
  yield* Effect.sleep(RETIRE_AFTER);

  const retired = yield* Effect.sync(() => {
    if (!idleNow(hub)) {
      return false;
    }

    hub.state.retiring = true;
    hub.entry.close();

    return true;
  });

  if (!retired) {
    return;
  }

  yield* Effect.logInfo("no connections, exiting");
  yield* Deferred.completeWith(hub.idle, Effect.undefined);
});

const evaluate = Effect.fnUntraced(function* evaluate(hub: Hub) {
  if (!(yield* Effect.sync(() => idleNow(hub)))) {
    return;
  }

  yield* Effect.forkIn(hub.scope)(retire(hub));
});

const decide = (hub: Hub, hello: typeof Hello.Type): typeof Reply.Type => {
  if (hub.state.retiring) {
    return { status: "replaced" };
  }

  if (Bun.semver.order(hello.version, version) > 0 && hub.state.opencode === 0) {
    hub.state.retiring = true;
    hub.entry.close();

    return { status: "replaced" };
  }

  if (hello.harness === "opencode") {
    hub.state.opencode += 1;
  }

  return { status: "accepted", version };
};

const connection = (socket: net.Socket, hub: Hub) =>
  Effect.scoped(
    Effect.gen(function* handleConnection() {
      const result = yield* Effect.result(readHello(socket));

      if (Result.isFailure(result)) {
        yield* Effect.logWarning(`closed before its harness arrived: ${result.failure}`);

        return yield* Effect.undefined;
      }

      const { frame: hello, rest } = result.success;
      yield* Effect.logInfo(`connection opened: ${hello.harness} ${hello.version}`);

      const reply = yield* Effect.sync(() => decide(hub, hello));
      socket.write(encodeReply(reply));

      if (reply.status === "replaced") {
        hub.sockets.delete(socket);
        socket.unref();
        yield* Effect.logInfo(`replacing hub ${version} for ${hello.harness} ${hello.version}`);
        yield* Deferred.completeWith(hub.idle, Effect.undefined);

        return yield* Effect.never;
      }

      if (hello.harness === "opencode") {
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => {
            hub.state.opencode -= 1;
          }),
        );
      }

      const transport = new StdioServerTransport(socket, socket);
      const closed = yield* Deferred.make<undefined>();
      const context = yield* Effect.context();
      const runSync = Effect.runSyncWith(context);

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
            onerror: (error) => {
              runSync(Effect.logError(error));
            },
          });

          const { onclose } = transport;
          Object.assign(transport, {
            onclose: () => {
              onclose?.();
              Deferred.doneUnsafe(closed, Effect.undefined);
            },
          });

          if (rest.length > 0) {
            socket.unshift(rest);
          }

          socket.resume();

          return handle;
        }),
        (handle) => Effect.promise(() => handle.close()),
      );

      return yield* Deferred.await(closed);
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          if (hub.sockets.has(socket)) {
            socket.destroy();
          }
        }),
      ),
      Effect.onExit(() => Effect.logInfo("connection closed")),
    ),
  );

const layer = Layer.effect(
  Service,
  Effect.gen(function* layer() {
    const paths = yield* hubPaths;

    const runConnection = yield* FiberSet.makeRuntime<Dependencies>();
    const state: HubState = { opencode: 0, retiring: false };
    const sockets = new Set<net.Socket>();

    const entry = yield* Effect.acquireRelease(
      Effect.sync(() => net.createServer()),
      (listener) =>
        Effect.sync(() => {
          state.retiring = true;

          if (listener.listening) {
            listener.close();
          }

          for (const socket of sockets) {
            socket.destroy();
          }
        }),
    );

    const hub: Hub = {
      entry,
      state,
      sockets,
      scope: yield* Effect.scope,
      idle: yield* Deferred.make<undefined>(),
      watches: new Map(),
    };

    entry.on("connection", (socket) => {
      socket.on("error", () => {
        socket.destroy();
      });

      if (state.retiring) {
        socket.destroy();

        return;
      }

      sockets.add(socket);
      runConnection(
        connection(socket, hub).pipe(
          Effect.ensuring(
            Effect.gen(function* removeSocket() {
              sockets.delete(socket);
              yield* evaluate(hub);
            }),
          ),
        ),
      );
    });

    const owned = yield* Effect.uninterruptible(bind(entry, paths));

    if (!owned) {
      return Service.of({ done: Effect.void });
    }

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

const CodemagicLayers = CodemagicClient.token.pipe(
  Effect.map((token) => Layer.merge(CodemagicSocket.layer(token), CodemagicClient.layer(token))),
  Layer.unwrap,
);

const configured = <A, R>(
  source: Effect.Effect<Source, never, A>,
  sourceLayer: Layer.Layer<A, Config.ConfigError, R>,
) =>
  Layer.build(sourceLayer).pipe(
    Effect.flatMap((context) => Effect.provide(source, context)),
    Effect.option,
  );

const RegistryLayer = Registry.layer(
  Effect.all(
    [
      configured(Lark.source, LarkLayers),
      configured(Gitlab.source, GitlabLayers),
      configured(Codemagic.source, CodemagicLayers),
    ],
    { concurrency: 1 },
  ).pipe(Effect.map(Array.getSomes)),
);

const CoreLayer = Layer.mergeAll(Feeds.layer, DecisionModel.layer, RegistryLayer).pipe(
  Layer.provide(FetchHttpClient.layer),
);

export const program = Effect.gen(function* program() {
  const context = yield* Layer.build(
    layer.pipe(
      Layer.provide(CoreLayer),
      Layer.provideMerge(
        ConfigProvider.layer(ConfigProvider.fromEnv({ preserveEmptyStrings: true })),
      ),
    ),
  );

  yield* Context.get(context, Service).done;
}).pipe(Effect.provideService(Logger.LogToStderr, true), Effect.scoped);

export const main = () => {
  BunRuntime.runMain(program, {
    teardown: (exit, onExit) => {
      if (Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)) {
        onExit(0);
      } else {
        Runtime.defaultTeardown(exit, onExit);
      }
    },
  });
};
