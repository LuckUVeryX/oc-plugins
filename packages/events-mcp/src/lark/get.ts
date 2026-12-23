import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import { ToolError } from "../source/contract.ts";
import type { Tool } from "../source/contract.ts";
import * as ToolInput from "../source/tool.ts";

const Envelope = Schema.Struct({
  code: Schema.Finite,
  msg: Schema.String,
  data: Schema.optionalKey(Schema.Json),
});

const ErrorResponse = Schema.Struct({
  response: Schema.Struct({ data: Schema.Struct({ code: Schema.Finite, msg: Schema.String }) }),
});

const HttpErrorResponse = Schema.Struct({ response: Schema.Struct({ status: Schema.Finite }) });

export type LarkRequester = (
  input: ToolInput.GetInput & { readonly path: typeof ToolInput.RestPath.Type },
  signal: AbortSignal,
) => Promise<Schema.Json>;

export const getLark = Effect.fn("Lark.get")(function* getLark(
  request: LarkRequester,
  input: ToolInput.GetInput,
): Effect.fn.Return<Schema.Json, ToolError> {
  const path = yield* Schema.decodeEffect(ToolInput.RestPath)(input.path).pipe(
    Effect.mapError((cause) => ToolError.make({ cause, message: "Invalid Lark GET path" })),
  );

  const response = yield* Effect.tryPromise({
    try: (signal) => request({ ...input, path }, signal),
    catch: (error) => {
      const apiError = Schema.decodeUnknownOption(ErrorResponse)(error);

      if (Option.isSome(apiError)) {
        return ToolError.make({
          message: `Lark API ${apiError.value.response.data.code}: ${apiError.value.response.data.msg}`,
        });
      }

      const http = Schema.decodeUnknownOption(HttpErrorResponse)(error);

      if (Option.isSome(http)) {
        return ToolError.make({
          message: `Lark HTTP ${http.value.response.status} on ${path}; check the path`,
        });
      }

      return ToolError.make({ message: String(error) });
    },
  });

  const envelope = yield* Schema.decodeUnknownEffect(Envelope)(response).pipe(
    Effect.mapError((cause) => ToolError.make({ message: "Invalid Lark response", cause })),
  );

  if (envelope.code !== 0) {
    return yield* ToolError.make({ message: `Lark API ${envelope.code}: ${envelope.msg}` });
  }

  return envelope.data ?? null;
});

export const makeGetTool = (request: LarkRequester): Tool =>
  ToolInput.makeTool({
    description:
      "Read Lark data with the app's permissions, for example to resolve a chat_id or read a message before arming a watch, or from inside its code. path starts with /, stays under /open-apis, and carries no query string or percent escapes. Pass parameters in query and page with page_token. Returns the response's data. Lark API errors include the API code and message.",
    input: ToolInput.GetInput,
    run: (input) => getLark(request, input),
  });
