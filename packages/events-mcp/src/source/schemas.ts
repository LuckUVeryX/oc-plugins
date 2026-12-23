import * as Data from "effect/Data";
import * as Schema from "effect/Schema";

export const SourceName = Schema.NonEmptyString.pipe(Schema.brand("SourceName"));

const HealthSchema = Schema.TaggedUnion({
  Live: {},
  Degraded: { reason: Schema.String },
});

export type HealthState = typeof HealthSchema.Type;

export const Health = Data.taggedEnum<HealthState>();

const QueryValue = Schema.Union([Schema.String, Schema.Finite, Schema.Boolean]);

const RelativePath = Schema.String.check(
  Schema.isPattern(/^\/[^?#\\\s]*$/u),
  Schema.isPattern(/^(?!.*(?:\/\/|\.\.))/u),
);

export const GitlabPath = RelativePath.pipe(Schema.brand("GitlabPath"));

export const RestPath = RelativePath.check(Schema.isPattern(/^[^%]*$/u)).pipe(
  Schema.brand("RestPath"),
);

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
