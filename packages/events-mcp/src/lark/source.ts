import * as Arr from "effect/Array";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import { SourceName } from "../source/contract.ts";
import type { EventType, Source } from "../source/contract.ts";
import { LarkAuth } from "./auth.ts";
import generated from "./events.json";
import * as Get from "./get.ts";
import { LarkSocket } from "./socket.ts";

const { map } = Arr;

const GeneratedEvents = Schema.Struct({
  events: Schema.Array(
    Schema.Struct({
      name: Schema.NonEmptyString,
      description: Schema.optionalKey(Schema.String),
      payloadSchema: Schema.JsonObject,
    }),
  ),
});

const source = Effect.gen(function* loadSource() {
  const catalog = yield* Schema.decodeEffect(GeneratedEvents)(generated).pipe(Effect.orDie);
  const auth = yield* LarkAuth.Service;
  const socket = yield* LarkSocket.Service;

  const events: readonly EventType[] = map(catalog.events, (event) => ({
    name: event.name,
    description: event.description ?? event.name,
    payload: event.payloadSchema,
    subscribe: () => socket.subscribe({ event: event.name }),
  }));

  return {
    name: SourceName.make("lark"),
    tools: { get: Get.makeGetTool(auth.request) },
    events,
    instructions:
      "Lark: read with lark_get to find a chat, message, or user id before arming a watch, or from inside its code.",
  } satisfies Source;
});

export const Lark = { source };
