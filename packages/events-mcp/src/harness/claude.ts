import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import { instructions, listEventsInstructions, variants } from "./harness.ts";
import type { Tools } from "./harness.ts";

export const harness: Tools = variants.Tools({
  capabilities: { experimental: { "claude/channel": {} } },
  instructions: instructions({
    arm: listEventsInstructions,
    wakes: [
      "Wakes arrive as a <channel> message tagged with watch_id and event. They are one-way. Act on them, and do not reply.",
    ],
  }),
  watchParams: Schema.Struct({}),
  bind: (send) =>
    Effect.succeed(({ id, event, text }) =>
      send({
        method: "notifications/claude/channel",
        params: { content: text, meta: { watch_id: id, event } },
      }),
    ),
});
