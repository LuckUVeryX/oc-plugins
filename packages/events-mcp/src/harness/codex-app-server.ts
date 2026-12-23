import { connect } from "node:net";

import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Fn from "effect/Function";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import Ws from "ws";

import { version } from "../version.ts";
import { WakeFailed } from "./harness.ts";

const TIMEOUT = "10 seconds";

const RpcError = Schema.Struct({ code: Schema.Finite, message: Schema.String });

const Frame = Schema.Union([
  Schema.Struct({ id: Schema.Int, result: Schema.Json, error: Schema.optionalKey(Schema.Never) }),
  Schema.Struct({ id: Schema.Int, error: RpcError, result: Schema.optionalKey(Schema.Never) }),
]);

const decodeFrame = Schema.decodeUnknownOption(Schema.fromJsonString(Frame));

const encodeRequest = Schema.encodeEffect(Schema.fromJsonString(Schema.JsonObject));

interface Session {
  readonly call: (
    method: string,
    params: Schema.JsonObject,
  ) => Effect.Effect<Schema.Json, WakeFailed>;
  readonly notify: (method: string) => Effect.Effect<void, WakeFailed>;
}

const unreachable = (socketPath: string, message: string) =>
  `Cannot reach the Codex app-server control socket at ${socketPath}: ${message}. Start Codex so its app-server daemon runs, then try again.`;

const open = (socketPath: string): Effect.Effect<Ws, WakeFailed, Scope.Scope> =>
  Effect.acquireRelease(
    Effect.callback<Ws, WakeFailed>((resume) => {
      const socket = new Ws("ws://localhost/", {
        createConnection: () => connect(socketPath),
      });

      const ready = () => {
        resume(Effect.succeed(socket));
      };

      const failed = (cause: Error) => {
        resume(
          Effect.fail(WakeFailed.make({ message: unreachable(socketPath, cause.message), cause })),
        );
      };

      socket.once("open", ready);
      socket.once("error", failed);

      return Effect.sync(() => {
        socket.off("open", ready);
        socket.off("error", failed);

        socket.on("error", Fn.constVoid);
        socket.close();
      });
    }),
    (socket) =>
      Effect.sync(() => {
        socket.close();
      }),
    { interruptible: true },
  );

const connectSession = Effect.fnUntraced(function* connectSocket(
  socketPath: string,
): Effect.fn.Return<Session, WakeFailed, Scope.Scope> {
  const socket = yield* open(socketPath);
  const events = yield* Queue.unbounded<typeof Frame.Type, WakeFailed>();

  const onMessage = (data: Ws.RawData) => {
    const decoded = decodeFrame(Buffer.isBuffer(data) ? data.toString("utf-8") : data);

    if (Option.isSome(decoded)) {
      Queue.offerUnsafe(events, decoded.value);
    }
  };

  const onClose = () => {
    Queue.failCauseUnsafe(events, Cause.fail(WakeFailed.make({ message: "the socket closed" })));
  };

  const onError = (cause: Error) => {
    Queue.failCauseUnsafe(events, Cause.fail(WakeFailed.make({ message: cause.message, cause })));
  };

  yield* Effect.acquireRelease(
    Effect.sync(() => {
      socket.on("message", onMessage);
      socket.on("close", onClose);
      socket.on("error", onError);

      return () => {
        socket.off("message", onMessage);
        socket.off("close", onClose);
        socket.off("error", onError);
      };
    }),
    (remove) => Effect.sync(remove),
  );

  let lastId = 0;

  const answer = (id: number): Effect.Effect<Schema.Json, WakeFailed> =>
    Queue.take(events).pipe(
      Effect.flatMap((frame) => {
        if (frame.id !== id) {
          return answer(id);
        }

        if (frame.error !== undefined) {
          return Effect.fail(
            WakeFailed.make({
              message: `Codex rejected the request: ${frame.error.message}`,
              cause: frame.error,
            }),
          );
        }

        return Effect.succeed(frame.result);
      }),
    );

  const send = Effect.fnUntraced(function* sendRequest(request: Schema.JsonObject) {
    const text = yield* encodeRequest(request).pipe(
      Effect.mapError((cause) => WakeFailed.make({ message: cause.message, cause })),
    );

    socket.send(text);
  });

  return {
    call: (method, params) =>
      Effect.suspend(() => {
        lastId += 1;
        const id = lastId;

        return send({ jsonrpc: "2.0", id, method, params }).pipe(Effect.andThen(answer(id)));
      }),
    notify: (method) => send({ jsonrpc: "2.0", method }),
  };
});

const withSession = <A>(
  socketPath: string,
  body: (session: Session) => Effect.Effect<A, WakeFailed>,
): Effect.Effect<A, WakeFailed> =>
  Effect.gen(function* initializeSession() {
    const session = yield* connectSession(socketPath);
    yield* session.call("initialize", {
      clientInfo: { name: "events-mcp", title: "events-mcp", version },
      capabilities: { experimentalApi: true },
    });
    yield* session.notify("initialized");

    return yield* body(session);
  }).pipe(
    Effect.scoped,
    Effect.timeoutOrElse({
      duration: TIMEOUT,
      orElse: () =>
        Effect.fail(
          WakeFailed.make({ message: unreachable(socketPath, `no answer within ${TIMEOUT}`) }),
        ),
    }),
  );

const ThreadRead = Schema.Struct({
  thread: Schema.Struct({
    id: Schema.String,
    status: Schema.Struct({ type: Schema.String }),
  }),
});

const readThread = Effect.fnUntraced(function* requestThread(session: Session, threadId: string) {
  const result = yield* session.call("thread/read", { threadId });

  const decoded = yield* Schema.decodeUnknownEffect(ThreadRead)(result).pipe(
    Effect.mapError((cause) =>
      WakeFailed.make({ message: "Codex returned an unexpected thread/read response", cause }),
    ),
  );

  if (decoded.thread.id !== threadId) {
    return yield* WakeFailed.make({
      message: `Codex answered for thread ${decoded.thread.id}`,
    });
  }

  return decoded;
});

const unknownThread = (threadId: string) =>
  `Codex does not know thread "${threadId}". Run printf %s "$CODEX_THREAD_ID" in this thread's shell and pass that exact value.`;

const checkThread = (socketPath: string, threadId: string) =>
  withSession(socketPath, (session) => readThread(session, threadId).pipe(Effect.asVoid)).pipe(
    Effect.mapError((cause) =>
      /no rollout found|thread not found/iu.test(cause.message)
        ? WakeFailed.make({ message: unknownThread(threadId), cause })
        : cause,
    ),
  );

interface QueueInput {
  readonly threadId: string;
  readonly text: string;
  readonly clientUserMessageId: string;
}

const queue = (socketPath: string, input: QueueInput) =>
  withSession(socketPath, (session) =>
    Effect.gen(function* enqueueMessage() {
      const { thread } = yield* readThread(session, input.threadId);
      yield* session.call("thread/queue/add", {
        threadId: input.threadId,
        input: [{ type: "text", text: input.text }],
        clientUserMessageId: input.clientUserMessageId,
      });

      if (thread.status.type === "notLoaded") {
        yield* session.call("thread/resume", { threadId: input.threadId });
      }
    }),
  );

export const AppServer = { checkThread, queue };
