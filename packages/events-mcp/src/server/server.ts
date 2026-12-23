import {
  fromJsonSchema,
  INVALID_PARAMS,
  ProtocolError,
  SUBSCRIPTION_ID_META_KEY,
  McpServer,
} from "@modelcontextprotocol/server";
import { pipe } from "effect";
import * as Array from "effect/Array";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Logger from "effect/Logger";
import * as Match from "effect/Match";
import * as Predicate from "effect/Predicate";
import * as Record from "effect/Record";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";

import * as Code from "../code/code.ts";
import * as DecisionModel from "../decision/decision-model.ts";
import type { Decide } from "../decision/decision-model.ts";
import { get } from "../harness/catalog.ts";
import type { Name as HarnessName } from "../harness/catalog.ts";
import type { Harness } from "../harness/harness.ts";
import type { EventType, SourceError, Tool } from "../source/contract.ts";
import * as Registry from "../source/registry.ts";
import { version } from "../version.ts";
import * as Feeds from "../watch/feeds.ts";
import { HEARTBEAT_MS, runWatch } from "../watch/watch.ts";
import type { Notification, Delivery } from "../watch/watch.ts";
import { decodeTarget, Invalid, targetSchemaDocument } from "./arguments.ts";
import { toolResult } from "./result.ts";
import { registerTools } from "./tools.ts";
import type { Watch } from "./tools.ts";

const DEFAULT_WATCH_SECONDS = 3600;

const DEFAULT_STEP_TIMEOUT_SECONDS = 120;

interface ServerOptions {
  readonly makeRunCode: typeof Code.makeRunCode;
  readonly harness: Harness;
  readonly config: ConfigProvider.ConfigProvider;
  readonly scope: Scope.Scope;
  readonly registry: Registry.Interface;
  readonly feeds: Feeds.Interface;
  readonly watches: Map<string, Watch>;
  readonly decide: Decide;
  readonly defaultExpiresInSeconds: number;
  readonly eventTimeoutSeconds: number;
}

const streamParams = Schema.toStandardSchemaV1(
  Schema.Struct({
    name: Schema.String,
    arguments: Schema.optionalKey(Schema.JsonObject),
    cursor: Schema.optionalKey(Schema.Unknown),
  }),
);

const protocolError = (error: Invalid | SourceError) =>
  Match.value(error).pipe(
    Match.tagsExhaustive({
      "Arguments.Invalid": ({ message }) => new ProtocolError(INVALID_PARAMS, message),
      "Source.Rejected": ({ message }) => new ProtocolError(-32_024, message),
      "Source.Unavailable": ({ message }) => new ProtocolError(-32_603, message),
    }),
  );

export type Arm = (
  name: string,
  target: string | undefined,
) => Effect.Effect<
  {
    readonly event: string;
    readonly params: Schema.JsonObject;
    readonly run: (delivery: Delivery) => Effect.Effect<string, SourceError>;
  },
  Invalid | SourceError
>;

const resolveParams = Effect.fnUntraced(function* resolveEventTarget(
  event: EventType,
  target: string | undefined,
) {
  if (event.target === undefined) {
    if (target === undefined) {
      return {};
    }

    return yield* Invalid.make({
      reason: "Target",
      message: `${event.name} does not take a target`,
    });
  }

  if (target === undefined) {
    return yield* Invalid.make({
      reason: "Target",
      message: `${event.name} needs a target. ${event.target.description}`,
    });
  }

  return yield* event.target
    .resolve(target)
    .pipe(
      Effect.mapError((error) =>
        Predicate.isTagged(error, "Source.Rejected")
          ? Invalid.make({ reason: "Target", message: error.message })
          : error,
      ),
    );
});

const body = (notification: Notification) => {
  switch (notification.type) {
    case "event": {
      return {
        eventId: notification.eventId,
        name: notification.name,
        timestamp: notification.timestamp,
        data: notification.data,
      };
    }

    case "error":
    case "terminated": {
      return { error: { code: -32_000, message: notification.reason } };
    }

    case "active": {
      return { heartbeatMs: HEARTBEAT_MS };
    }

    case "heartbeat": {
      return {};
    }

    default: {
      const _exhaustive: never = notification;

      return _exhaustive;
    }
  }
};

const listEvents = (options: ServerOptions) =>
  pipe(
    options.registry.events,
    Array.map((event) => ({
      name: event.name,
      description: Array.join(
        [
          event.description || event.name,
          ...(event.recipe === undefined ? [] : [event.recipe[options.harness._tag]]),
        ],
        "\n\n",
      ),
      delivery: ["push"],
      inputSchema: targetSchemaDocument(event.target),

      payloadSchema: { anyOf: [event.payload, { type: "object" }] },
    })),
  );

export type Catalogue = ReturnType<typeof listEvents>;

const buildServer = (options: ServerOptions): McpServer => {
  const run = Effect.runPromiseWith(
    Context.make(Logger.LogToStderr, true).pipe(
      Context.add(ConfigProvider.ConfigProvider, options.config),
    ),
  );

  const toolPaths = pipe(
    options.registry.sources,
    Array.flatMap((source) =>
      pipe(
        Record.keys(source.tools),
        Array.map((name) => `tools.${source.name}.${name}`),
      ),
    ),
  );

  const server = new McpServer(
    { name: "events-mcp", version },
    {
      capabilities: options.harness.capabilities,
      instructions: options.harness.instructions(options.registry.sources),
    },
  );

  const registerTool = (name: string, tool: Tool) =>
    server.registerTool(
      name,
      {
        description: tool.description,
        inputSchema: fromJsonSchema({ ...tool.inputSchema, additionalProperties: false }),
      },
      (input) => tool.run(input).pipe(toolResult, run),
    );

  for (const source of options.registry.sources) {
    for (const [name, tool] of Record.toEntries(source.tools)) {
      registerTool(`${source.name}_${name}`, tool);
    }
  }

  const catalogue = listEvents(options);

  const arm: Arm = Effect.fnUntraced(function* armEvent(name: string, target: string | undefined) {
    const event = options.registry.get(name);

    if (event === undefined) {
      return yield* Invalid.make({
        reason: "UnknownEvent",
        message: `Unknown event: ${name}; choose a listed event`,
      });
    }

    const params = yield* resolveParams(event, target);

    return {
      event: event.name,
      params,
      run: (delivery: Delivery) =>
        runWatch({
          eventType: event,
          params,
          eventTimeoutSeconds: options.eventTimeoutSeconds,
          ...delivery,
        }).pipe(Effect.provideService(Feeds.Service, options.feeds)),
    };
  });

  if (Predicate.isTagged(options.harness, "Tools")) {
    registerTools({
      server,
      harness: options.harness,
      scope: options.scope,
      run,
      arm,
      watches: options.watches,
      compile: (code) =>
        Code.makeWatchState.pipe(
          Effect.map((state) =>
            options.makeRunCode({
              code,
              state,
              sources: options.registry.sources,
              decide: options.decide,
            }),
          ),
        ),
      catalogue,
      toolPaths,
      defaultExpiresInSeconds: options.defaultExpiresInSeconds,
    });

    return server;
  }

  registerTool("decide", Code.decideTool(options.decide));

  server.server.setRequestHandler(
    "events/list",
    { params: Schema.toStandardSchemaV1(Schema.Struct({})) },
    () => ({ events: catalogue }),
  );

  server.server.setRequestHandler("events/stream", { params: streamParams }, (params, ctx) => {
    const notify = (notification: Notification) =>
      Effect.promise(() =>
        ctx.mcpReq.notify({
          method: `notifications/events/${notification.type}`,
          params: {
            ...body(notification),
            cursor: null,
            _meta: { [SUBSCRIPTION_ID_META_KEY]: ctx.mcpReq.id },
          },
        }),
      );

    return run(
      Effect.gen(function* streamEvents() {
        if (params.cursor !== undefined && params.cursor !== null) {
          return yield* Invalid.make({
            reason: "Cursor",
            message: "Events are live-only; omit cursor or set it to null",
          });
        }

        const { target } = yield* decodeTarget(params.arguments ?? {});
        const armed = yield* arm(params.name, target);

        yield* armed.run({ notify });

        return {};
      }).pipe(Effect.mapError(protocolError)),
      { signal: ctx.mcpReq.signal },
    );
  });

  return server;
};

export const make = (options: {
  readonly makeRunCode?: typeof Code.makeRunCode | undefined;
  readonly harness: HarnessName;

  readonly scope: Scope.Scope;

  readonly watches: Map<string, Watch>;
  readonly defaultExpiresInSeconds?: number;
  readonly eventTimeoutSeconds?: number;
}): Effect.Effect<McpServer, never, Registry.Service | Feeds.Service | DecisionModel.Service> =>
  Effect.gen(function* createServer() {
    const registry = yield* Registry.Service;
    const feeds = yield* Feeds.Service;
    const decisionModel = yield* DecisionModel.Service;
    const config = yield* ConfigProvider.ConfigProvider;

    return buildServer({
      makeRunCode: options.makeRunCode ?? Code.makeRunCode,
      harness: get(options.harness),
      config,
      scope: options.scope,
      watches: options.watches,
      registry,
      feeds,
      decide: decisionModel.decide,
      defaultExpiresInSeconds: options.defaultExpiresInSeconds ?? DEFAULT_WATCH_SECONDS,
      eventTimeoutSeconds: options.eventTimeoutSeconds ?? DEFAULT_STEP_TIMEOUT_SECONDS,
    });
  });

export const Server = { make };
