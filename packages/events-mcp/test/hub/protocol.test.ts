import { Socket } from "node:net";

import { gen, property } from "@anomaly/tear/pbt";
import { propTest } from "@anomaly/tear/pbt/vitest";
import { Effect } from "effect";
import { expect } from "vitest";

import { encodeReply, readReply } from "../../src/hub/protocol.ts";

const reply = { status: "accepted", version: "1.2.3" } as const;
const line = Buffer.from(encodeReply(reply));

propTest(
  "a split hub reply preserves all bytes after the newline",
  { maxRuns: 100 },
  property(
    gen.record({
      split: gen.int({ min: 0, max: line.length - 1 }),
      bytes: gen.array(gen.int({ min: 0, max: 255 }), { maxLength: 32 }),
    }),
    async ({ split, bytes }) => {
      const socket = new Socket();
      try {
        const result = Effect.runPromise(readReply(socket));
        if (split > 0) socket.emit("data", line.subarray(0, split));
        socket.emit("data", Buffer.concat([line.subarray(split), Buffer.from(bytes)]));
        const { frame, rest } = await result;
        expect(frame, "handshake reply").toEqual(reply);
        expect([...rest], "MCP bytes").toEqual(bytes);
      } finally {
        socket.destroy();
      }
    },
  ),
);
