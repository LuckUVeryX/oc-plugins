import { homedir } from "node:os";

import * as BunFileSystem from "@effect/platform-bun/BunFileSystem";
import * as BunPath from "@effect/platform-bun/BunPath";
import * as Config from "effect/Config";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

const platform = Layer.merge(BunFileSystem.layer, BunPath.layer);

const directories = Effect.gen(function* directories() {
  const { join } = yield* Path.Path;
  const state = join(homedir(), ".local", "state", "events-hub");
  const override = yield* Config.option(Config.String("EVENTS_MCP_HUB_DIR"));

  if (Option.isSome(override) && override.value !== "") {
    return { runtime: join(override.value, "run"), state: join(override.value, "state") };
  }

  if (process.platform === "darwin") {
    return { runtime: state, state };
  }

  const xdg = yield* Config.option(Config.String("XDG_RUNTIME_DIR"));
  const uid = process.getuid?.();

  if (uid === undefined) {
    return yield* Effect.die(new Error("events-mcp needs a POSIX user id (Linux or macOS)"));
  }

  const directory =
    Option.isSome(xdg) && xdg.value !== "" ? xdg.value : join("/run/user", String(uid));

  return { runtime: join(directory, "events-hub"), state };
}).pipe(Effect.orDie);

const descriptor = Schema.decodeUnknownEffect(Schema.Struct({ fd: Schema.Int }));

export const hubPaths = Effect.gen(function* hubPaths() {
  const context = yield* Layer.build(platform);
  const fs = Context.get(context, FileSystem.FileSystem);
  const { join } = Context.get(context, Path.Path);
  const { runtime, state } = yield* Effect.provide(directories, context);

  const ensureDirectory = (path: string) =>
    fs.makeDirectory(path, { recursive: true, mode: 0o700 }).pipe(
      Effect.mapError(
        (cause) => new Error(`events-mcp: cannot create the hub directory ${path}`, { cause }),
      ),
      Effect.orDie,
    );

  yield* ensureDirectory(runtime);
  const socket = join(runtime, "hub.sock");

  const openLog = Effect.gen(function* openLog() {
    yield* ensureDirectory(state);
    const log = yield* fs.open(join(state, "hub.log"), { flag: "a", mode: 0o600 });

    return yield* descriptor(log);
  }).pipe(Effect.orDie);

  return {
    socket,
    locks: join(runtime, "locks"),
    openLog,
    removeSocket: fs.remove(socket, { force: true }).pipe(Effect.orDie),
  };
});

export type HubPaths = Effect.Success<typeof hubPaths>;
