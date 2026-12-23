import * as Effect from "effect/Effect";
import * as Record from "effect/Record";
import * as Schema from "effect/Schema";

import { ToolError } from "./contract.ts";
import type { Tool } from "./contract.ts";
import type { GetInput as GetInputSchema } from "./schemas.ts";

export type GetInput = typeof GetInputSchema.Type;

export { GetInput, GitlabPath, RestPath } from "./schemas.ts";

export const makeTool = <Input>(options: {
  readonly description: string;
  readonly input: Schema.Decoder<Input>;
  readonly run: (input: Input) => Effect.Effect<Schema.Json, ToolError>;
}): Tool => {
  const decode = Schema.decodeUnknownEffect(options.input);
  const { schema, definitions } = Schema.toJsonSchemaDocument(options.input);

  return {
    description: options.description,
    inputSchema: Record.isEmptyRecord(definitions) ? schema : { ...schema, $defs: definitions },
    run: (input) =>
      decode(input).pipe(
        Effect.mapError((issue) => ToolError.make({ message: issue.message, cause: issue })),
        Effect.flatMap(options.run),
      ),
  };
};
