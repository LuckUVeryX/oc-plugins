import type net from "node:net";

import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";

import { names } from "../harness/catalog.ts";

export const Version = Schema.String.check(
  Schema.isPattern(/^\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$/u),
);

export const Hello = Schema.Struct({
  harness: Schema.Literals(names),
  version: Version,
});

const helloJson = Schema.encodeResult(Schema.fromJsonString(Hello));

export const encodeHello = (hello: typeof Hello.Type) => `${Result.getOrThrow(helloJson(hello))}\n`;

export const Reply = Schema.Union([
  Schema.Struct({ status: Schema.Literal("accepted"), version: Version }),
  Schema.Struct({ status: Schema.Literal("replaced") }),
]);

const replyJson = Schema.encodeResult(Schema.fromJsonString(Reply));

export const encodeReply = (reply: typeof Reply.Type) => `${Result.getOrThrow(replyJson(reply))}\n`;

const MAX_FRAME_BYTES = 512;

export const HANDSHAKE_MS = 5000;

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

        if (end === -1) {
          resume(Effect.fail("invalid"));

          return;
        }

        length += chunk.copy(line, length, 0, end);
        const frame = decode(line.toString("utf-8", 0, length));

        if (Option.isNone(frame)) {
          resume(Effect.fail("invalid"));

          return;
        }

        resume(Effect.succeed({ frame: frame.value, rest: chunk.subarray(end + 1) }));
      };

      if (socket.destroyed) {
        onClose();

        return Effect.void;
      }

      socket.on("data", onData);
      socket.once("close", onClose);

      return Effect.sync(detach);
    }).pipe(Effect.timeout(HANDSHAKE_MS));
};

export const readHello = reader(Hello);

export const readReply = reader(Reply);
