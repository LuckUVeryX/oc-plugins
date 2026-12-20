import { Effect, Schema } from "effect";

import { ToolError, type Tool } from "./contract.ts";

const QueryValue = Schema.Union([Schema.String, Schema.Finite, Schema.Boolean]);

export const GetInput = Schema.Struct({
  path: Schema.String.annotate({
    description: "Endpoint path after the API prefix. Starts with / and has no query string.",
  }),
  query: Schema.optionalKey(
    Schema.Record(Schema.String, QueryValue).annotate({
      description: "Query parameters as name and value pairs. Numbers and booleans are allowed.",
    }),
  ),
});
export type GetInput = typeof GetInput.Type;

export const validPath = (path: string) =>
  path.startsWith("/") && !path.includes("//") && !path.includes("..") && !/[?#\\%\s]/.test(path);

export const makeTool = <Input>(options: {
  readonly description: string;
  readonly input: Schema.Decoder<Input>;
  readonly run: (input: Input) => Effect.Effect<Schema.Json, ToolError>;
}): Tool => {
  const decode = Schema.decodeUnknownEffect(options.input);
  const { schema, definitions } = Schema.toJsonSchemaDocument(options.input);
  return {
    description: options.description,
    inputSchema: Object.keys(definitions).length === 0 ? schema : { ...schema, $defs: definitions },
    run: (input) =>
      decode(input).pipe(
        Effect.mapError((issue) => new ToolError({ message: issue.message })),
        Effect.flatMap(options.run),
      ),
  };
};
