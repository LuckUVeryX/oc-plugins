import * as Schema from "effect/Schema";

const GitlabEventSchema = Schema.Struct({
  name: Schema.NonEmptyString,
  description: Schema.NonEmptyString,
  query: Schema.NonEmptyString,
  payload: Schema.JsonObject,
});

export { GitlabEventSchema as GitlabEvent };

export type GitlabEvent = typeof GitlabEventSchema.Type;

const GitlabCatalog = Schema.Struct({ events: Schema.Array(GitlabEventSchema) });

export const decodeGitlabCatalog = (input: Schema.Json): typeof GitlabCatalog.Type => {
  Schema.asserts(GitlabCatalog, input);

  return input;
};
