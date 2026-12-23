import { strict as assert } from "node:assert";
import { fileURLToPath } from "node:url";

import * as BunFileSystem from "@effect/platform-bun/BunFileSystem";
import * as BunRuntime from "@effect/platform-bun/BunRuntime";
import { pipe } from "effect";
import * as Array from "effect/Array";
import * as Config from "effect/Config";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as Option from "effect/Option";
import * as Order from "effect/Order";
import * as Record from "effect/Record";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import * as String from "effect/String";

import { decodeGitlabCatalog } from "../../packages/events-mcp/src/gitlab/catalog.ts";

const target = new URL("../../packages/events-mcp/src/gitlab/", import.meta.url);

const output = fileURLToPath(new URL("events.json", target));

const check = process.argv.includes("--check");

interface TypeRef {
  readonly kind: string;
  readonly name: string | null;
  readonly ofType?: TypeRef | null | undefined;
}

const TypeRefSchema: Schema.Codec<TypeRef, TypeRef> = Schema.Struct({
  kind: Schema.String,
  name: Schema.NullOr(Schema.String),
  ofType: Schema.suspend(() => TypeRefSchema).pipe(Schema.NullOr, Schema.optionalKey),
});

const ArgumentDef = Schema.Struct({
  name: Schema.String,
  description: Schema.NullOr(Schema.String),
  type: TypeRefSchema,
});

const FieldDefSchema = Schema.Struct({
  name: Schema.String,
  description: Schema.NullOr(Schema.String),
  args: Schema.Array(ArgumentDef),
  type: TypeRefSchema,
});

type FieldDef = typeof FieldDefSchema.Type;

const TypeDefSchema = Schema.Struct({
  kind: Schema.String,
  name: Schema.String,
  fields: FieldDefSchema.pipe(Schema.Array, Schema.NullOr, Schema.optionalKey),
  enumValues: Schema.Struct({ name: Schema.String }).pipe(
    Schema.Array,
    Schema.NullOr,
    Schema.optionalKey,
  ),
});

type TypeDef = typeof TypeDefSchema.Type;

const Envelope = Schema.Struct({
  data: Schema.optionalKey(
    Schema.Struct({
      __schema: Schema.Struct({ types: Schema.Array(TypeDefSchema) }),
    }),
  ),
  errors: Schema.Struct({ message: Schema.String }).pipe(Schema.Array, Schema.optionalKey),
});

type Json = Schema.Json;

type JsonObject = Schema.JsonObject;

interface Selection {
  readonly scalars: readonly string[];
  readonly objects: Readonly<Record<string, readonly string[]>>;
}

const PROJECT_FIELDS = ["id", "fullPath", "name", "webUrl"];

const USER_FIELDS = ["username", "name"];

const SELECTIONS = {
  Pipeline: {
    scalars: [
      "id",
      "iid",
      "name",
      "status",
      "ref",
      "sha",
      "source",
      "path",
      "duration",
      "failureReason",
      "createdAt",
      "updatedAt",
      "finishedAt",
    ],
    objects: {
      detailedStatus: ["name", "label", "text"],
      project: PROJECT_FIELDS,
      mergeRequest: ["id", "iid", "title", "state", "webUrl"],
      user: USER_FIELDS,
    },
  },
  CiJob: {
    scalars: [
      "id",
      "name",
      "status",
      "kind",
      "refName",
      "shortSha",
      "webPath",
      "duration",
      "queuedDuration",
      "failureMessage",
      "allowFailure",
      "retryable",
      "manualJob",
      "createdAt",
      "startedAt",
      "finishedAt",
    ],
    objects: {
      stage: ["name", "status"],
      project: PROJECT_FIELDS,
      pipeline: ["id", "iid", "path"],
    },
  },
  MergeRequest: {
    scalars: [
      "id",
      "iid",
      "name",
      "title",
      "state",
      "draft",
      "mergeStatusEnum",
      "detailedMergeStatus",
      "mergeable",
      "approved",
      "approvalsLeft",
      "approvalsRequired",
      "createdAt",
      "updatedAt",
      "mergedAt",
      "closedAt",
      "sourceBranch",
      "targetBranch",
      "diffHeadSha",
      "webUrl",
    ],
    objects: {
      project: PROJECT_FIELDS,
      author: USER_FIELDS,
      headPipeline: ["id", "iid", "status", "ref", "sha", "path", "updatedAt"],
    },
  },
} as const satisfies Record<string, Selection>;

type EventConfig = {
  readonly field: string;
  readonly when: string;
} & (
  | { readonly selection: keyof typeof SELECTIONS; readonly fragment?: false }
  | { readonly selection: "MergeRequest"; readonly fragment: true }
);

const EVENTS: readonly EventConfig[] = [
  {
    field: "ciPipelineStatusesUpdated",
    selection: "Pipeline",
    when: "Watch the pipeline status changes in a project, or for one commit.",
  },
  {
    field: "ciPipelineStatusUpdated",
    selection: "Pipeline",
    when: "Follow one pipeline through its status changes.",
  },
  {
    field: "ciJobStatusUpdated",
    selection: "CiJob",
    when: "Follow one job through its status changes, for example while a retry runs.",
  },
  {
    field: "mergeRequestMergeStatusUpdated",
    selection: "MergeRequest",
    fragment: true,
    when: "Follow one merge request while GitLab recomputes whether it can merge.",
  },
];

const allowed = pipe(
  EVENTS,
  Array.map((event) => event.field),
);

const child = (ref: TypeRef): TypeRef => {
  if (ref.ofType === null || ref.ofType === undefined) {
    throw new Error(`Missing ofType on ${ref.kind}`);
  }

  return ref.ofType;
};

interface NamedRef {
  readonly kind: string;
  readonly name: string;
}

const named = (ref: TypeRef): NamedRef => {
  if (ref.kind === "NON_NULL" || ref.kind === "LIST") {
    return named(child(ref));
  }

  if (ref.name === null) {
    throw new Error(`Missing name on ${ref.kind}`);
  }

  return { kind: ref.kind, name: ref.name };
};

const isNonNull = (ref: TypeRef): boolean => ref.kind === "NON_NULL";

const graphqlType = (ref: TypeRef): string => {
  if (ref.kind === "NON_NULL") {
    return `${graphqlType(child(ref))}!`;
  }

  if (ref.kind === "LIST") {
    return `[${graphqlType(child(ref))}]`;
  }

  if (ref.name === null) {
    throw new Error(`Missing name on ${ref.kind}`);
  }

  return ref.name;
};

const fieldOf = (type: TypeDef, name: string): FieldDef => {
  const field = Array.findFirst(type.fields ?? [], (candidate) => candidate.name === name);

  if (Option.isNone(field)) {
    throw new Error(`${type.name}.${name} is missing from the schema`);
  }

  return field.value;
};

const scalarField = (type: TypeDef, name: string): FieldDef => {
  const field = fieldOf(type, name);

  if (
    pipe(
      field.args,
      Array.some((argument) => isNonNull(argument.type)),
    )
  ) {
    throw new Error(`${type.name}.${name} requires arguments`);
  }

  const resolved = named(field.type);

  if (resolved.kind !== "SCALAR" && resolved.kind !== "ENUM") {
    throw new Error(`${type.name}.${name} is ${resolved.kind}, not a scalar or enum`);
  }

  return field;
};

const objectField = (type: TypeDef, name: string) => {
  const field = fieldOf(type, name);
  const resolved = named(field.type);

  if (resolved.kind !== "OBJECT" && resolved.kind !== "INTERFACE") {
    throw new Error(`${type.name}.${name} is ${resolved.kind}, not an object or interface`);
  }

  return { field, name: resolved.name };
};

const propertySchema = (ref: TypeRef, types: (name: string) => TypeDef): JsonObject => {
  const resolved = named(ref);

  if (resolved.kind === "ENUM") {
    const definition = types(resolved.name);

    const values = pipe(
      definition.enumValues ?? [],
      Array.map((value) => value.name),
    );

    if (values.length === 0) {
      throw new Error(`Enum ${definition.name} has no values`);
    }

    return { type: "string", enum: values };
  }

  if (resolved.kind !== "SCALAR") {
    throw new Error(`Unhandled ${resolved.kind} ${resolved.name}`);
  }

  switch (resolved.name) {
    case "Int": {
      return { type: "integer" };
    }

    case "Float": {
      return { type: "number" };
    }

    case "Boolean": {
      return { type: "boolean" };
    }

    case "ID":
    case "String":
    case "Time":
    case "Duration":
    case "Date": {
      return { type: "string" };
    }

    default: {
      if (String.endsWith("ID")(resolved.name)) {
        return { type: "string" };
      }

      throw new Error(`Unhandled scalar ${resolved.name}`);
    }
  }
};

const selectionText = (selection: Selection): string =>
  Array.join(
    [
      ...selection.scalars,
      ...pipe(
        Record.toEntries(selection.objects),
        Array.map(([name, scalars]) => `${name} { ${Array.join(scalars, " ")} }`),
      ),
    ],
    " ",
  );

type Property = readonly [name: string, field: FieldDef, schema: Json];

const objectSchema = (properties: readonly Property[]): JsonObject => {
  const base = {
    type: "object",
    properties: Record.fromEntries(
      pipe(
        properties,
        Array.map(([name, , schema]): [string, Json] => [name, schema]),
      ),
    ),
  };

  const required = pipe(
    properties,
    Array.filter(([, field]) => isNonNull(field.type)),
    Array.map(([name]) => name),
  );

  return required.length === 0 ? base : { ...base, required };
};

const scalarProperties = (
  type: TypeDef,
  names: readonly string[],
  types: (name: string) => TypeDef,
): Property[] =>
  pipe(
    names,
    Array.map((name): Property => {
      const field = scalarField(type, name);

      return [name, field, propertySchema(field.type, types)];
    }),
  );

const payloadSchema = (
  selectionType: TypeDef,
  selection: Selection,
  types: (name: string) => TypeDef,
): JsonObject =>
  objectSchema([
    ...scalarProperties(selectionType, selection.scalars, types),
    ...pipe(
      Record.toEntries(selection.objects),
      Array.map(([name, children]): Property => {
        const nested = objectField(selectionType, name);

        return [
          name,
          nested.field,
          objectSchema(scalarProperties(types(nested.name), children, types)),
        ];
      }),
    ),
  ]);

const parenthesized = (items: readonly string[]): string =>
  items.length === 0 ? "" : `(${Array.join(items, ", ")})`;

const queryFor = (field: FieldDef, selection: string): string => {
  const variables = pipe(
    field.args,
    Array.map((argument) => `$${argument.name}: ${graphqlType(argument.type)}`),
    parenthesized,
  );

  const parameters = pipe(
    field.args,
    Array.map((argument) => `${argument.name}: $${argument.name}`),
    parenthesized,
  );

  return `subscription${variables} { ${field.name}${parameters} { ${selection} } }`;
};

const generate = (envelope: typeof Envelope.Type) => {
  if (envelope.errors !== undefined && envelope.errors.length > 0) {
    throw new Error(
      `GitLab introspection failed: ${pipe(
        envelope.errors,
        Array.map((e) => e.message),
        Array.join("; "),
      )}`,
    );
  }

  if (envelope.data === undefined) {
    throw new Error("GitLab introspection returned no data");
  }

  const all = envelope.data.__schema.types;

  const types = (name: string): TypeDef => {
    const type = Array.findFirst(all, (candidate) => candidate.name === name);

    if (Option.isNone(type)) {
      throw new Error(`${name} is missing from the schema`);
    }

    return type.value;
  };

  const subscription = types("Subscription");

  assert.equal(
    new Set(allowed).size,
    allowed.length,
    "The GitLab generator allowlist has duplicate fields",
  );

  const events = pipe(
    EVENTS,
    Array.map((event) => {
      const field = fieldOf(subscription, event.field);
      const selection: Selection = SELECTIONS[event.selection];
      const returnType = named(field.type);

      if (event.fragment === true) {
        if (returnType.kind !== "UNION") {
          throw new Error(`${event.field} returns ${returnType.kind}, not a union`);
        }
      } else if (returnType.name !== event.selection) {
        throw new Error(`${event.field} returns ${returnType.name}, not ${event.selection}`);
      }

      const selectionType = types(event.selection);
      const inner = selectionText(selection);

      const selectionSet =
        event.fragment === true ? `... on ${event.selection} { ${inner} }` : inner;

      const payload = payloadSchema(selectionType, selection, types);

      return {
        name: event.field,
        description: event.when,
        query: queryFor(field, selectionSet),
        payload,
      };
    }),
  );

  return { events };
};

const verify = Effect.fn("Gitlab.verify")(function* verify(text: string) {
  const json = yield* Schema.decodeEffect(Schema.fromJsonString(Schema.Json))(text);
  const catalog = decodeGitlabCatalog(json);
  assert.deepEqual(
    Array.sort(
      pipe(
        catalog.events,
        Array.map((event) => event.name),
      ),
      Order.String,
    ),
    Array.sort(allowed, Order.String),
    "Generated GitLab events no longer match the allowlist",
  );

  for (const event of catalog.events) {
    assert.equal(event.payload["type"], "object", `${event.name} payload must be an object`);
    assert.ok(
      String.startsWith("subscription")(event.query),
      `${event.name} query must be a subscription`,
    );
  }

  return catalog;
});

const main = Effect.gen(function* generateGitlab() {
  const fs = yield* FileSystem.FileSystem;

  if (check) {
    const existing = yield* fs.readFileString(output);
    const catalog = yield* verify(existing);

    return yield* Console.error(`Verified ${catalog.events.length} GitLab event schemas.`);
  }

  const configured = yield* Config.String("GITLAB_HOST").pipe(
    Config.withDefault(""),
    Config.map(String.trim),
  );

  const host = configured.length === 0 ? "gitlab.com" : configured;

  const token = yield* Config.Redacted("GITLAB_TOKEN").pipe(
    Config.withDefault(Redacted.make("")),
    Config.map((secret) => secret.pipe(Redacted.value, String.trim)),
  );

  if (token.length === 0) {
    return yield* Effect.fail(
      `GITLAB_TOKEN is required to regenerate the GitLab catalog; set it to a read_api token for ${host}`,
    );
  }

  const TYPE_REF_SELECTION =
    "type { kind name ofType { kind name ofType { kind name ofType { kind name } } } }";

  const request = yield* HttpClientRequest.post(`https://${host}/api/graphql`).pipe(
    HttpClientRequest.bearerToken(token),
    HttpClientRequest.bodyJson({
      query: `query Introspection {
  __schema {
    types {
      kind
      name
      fields {
        name
        description
        args {
          name
          description
          ${TYPE_REF_SELECTION}
        }
        ${TYPE_REF_SELECTION}
      }
      enumValues { name }
    }
  }
}`,
    }),
  );

  const response = yield* HttpClient.execute(request);
  yield* HttpClientResponse.filterStatusOk(response);
  const envelope = yield* HttpClientResponse.schemaBodyJson(Envelope)(response);
  const text = `${yield* Schema.encodeEffect(Schema.fromJsonString(Schema.Json, { space: 2 }))(generate(envelope))}\n`;
  yield* verify(text);
  yield* fs.makeDirectory(fileURLToPath(target), { recursive: true });
  yield* fs.writeFileString(output, text);

  return yield* Console.error(`Generated ${EVENTS.length} GitLab event schemas.`);
});

BunRuntime.runMain(main.pipe(Effect.provide([BunFileSystem.layer, FetchHttpClient.layer])));
