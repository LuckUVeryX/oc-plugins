import { Socket } from "node:net";

import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Schema from "effect/Schema";

import { encodeReply, readReply } from "../../src/hub/protocol.ts";

const reply = { status: "accepted", version: "1.2.3" } as const;

const line = Buffer.from(encodeReply(reply));

it.effect.prop(
  "a split hub reply preserves all bytes after the newline",
  {
    split: Schema.Int.check(Schema.isBetween({ minimum: 0, maximum: line.length - 1 })),
    bytes: Schema.Array(Schema.Int.check(Schema.isBetween({ minimum: 0, maximum: 255 }))).check(
      Schema.isMaxLength(32),
    ),
  },
  ({ split, bytes }) =>
    Effect.gen(function* splitReply() {
      const socket = new Socket();
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => {
          socket.destroy();
        }),
      );
      const result = yield* Effect.forkChild(readReply(socket), { startImmediately: true });

      if (split > 0) {
        socket.emit("data", line.subarray(0, split));
      }

      socket.emit("data", Buffer.concat([line.subarray(split), Buffer.from(bytes)]));
      const { frame, rest } = yield* Fiber.join(result);
      expect(frame, "handshake reply").toEqual(reply);
      expect([...rest], "MCP bytes").toEqual(bytes);
    }),
  { arbitrary: { runs: 100 } },
);
