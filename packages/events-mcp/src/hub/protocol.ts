import type net from "node:net";

import { Effect, Option, Schema } from "effect";

import { names } from "../harness/catalog.ts";

export const Version = Schema.String.check(
  Schema.isPattern(/^\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$/),
);

export const Hello = Schema.Struct({
  harness: Schema.Literals(names),
  version: Version,
});
export type Hello = typeof Hello.Type;

export const Reply = Schema.Union([
  Schema.Struct({ status: Schema.Literal("accepted"), version: Version }),
  Schema.Struct({ status: Schema.Literal("replaced") }),
]);
export type Reply = typeof Reply.Type;

export const encodeReply = (reply: Reply) => `${JSON.stringify(reply)}\n`;

// The first frame ends at the newline. The same read can contain MCP data.
const MAX_FRAME_BYTES = 512;
export const HANDSHAKE_MS = 5_000;

const reader = <A>(schema: Schema.Decoder<A>) => {
  const decode = Schema.decodeUnknownOption(Schema.fromJsonString(schema));
  return (socket: net.Socket) =>
    Effect.callback<{ frame: A; rest: Buffer }, "closed" | "invalid">((resume) => {
      const line = Buffer.alloc(MAX_FRAME_BYTES);
      let length = 0;
      const detach = () => {
        socket.off("data", onData);
        socket.off("close", onClose);
        socket.pause();
      };
      const onClose = () => {
        detach();
        resume(Effect.fail("closed"));
      };
      const onData = (chunk: Buffer) => {
        const remaining = MAX_FRAME_BYTES - length;
        const end = chunk.subarray(0, remaining + 1).indexOf(0x0a);
        if (end === -1 && chunk.length <= remaining) {
          length += chunk.copy(line, length);
          return;
        }
        detach();
        if (end === -1) return resume(Effect.fail("invalid"));
        length += chunk.copy(line, length, 0, end);
        const frame = decode(line.toString("utf8", 0, length));
        if (Option.isNone(frame)) return resume(Effect.fail("invalid"));
        resume(Effect.succeed({ frame: frame.value, rest: chunk.subarray(end + 1) }));
      };
      if (socket.destroyed) return onClose();
      socket.on("data", onData);
      socket.once("close", onClose);
      return Effect.sync(detach);
    }).pipe(Effect.timeout(HANDSHAKE_MS));
};

export const readHello = reader(Hello);
export const readReply = reader(Reply);
