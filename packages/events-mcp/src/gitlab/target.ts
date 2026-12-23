import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Record from "effect/Record";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as SchemaTransformation from "effect/SchemaTransformation";
import * as String from "effect/String";

import { Rejected, Unavailable } from "../source/contract.ts";
import type { EventType, SourceError } from "../source/contract.ts";
import type * as GitlabClient from "./client.ts";

export const NoteableType = Schema.Literals(["merge_request", "issue"]);

export const PositiveId = Schema.Int.check(Schema.isGreaterThan(0)).pipe(
  Schema.brand("Gitlab.PositiveId"),
);

const PositiveIdFromString = Schema.String.check(Schema.isPattern(/^\d+$/u)).pipe(
  Schema.decodeTo(PositiveId, SchemaTransformation.numberFromString),
);

const CommitSha = Schema.String.pipe(
  Schema.decodeTo(
    Schema.String.check(Schema.isPattern(/^(?:[0-9a-f]{40}|[0-9a-f]{64})$/u)),
    SchemaTransformation.toLowerCase(),
  ),
  Schema.brand("Gitlab.CommitSha"),
);

const trimSlashes = String.replaceAll(/^\/+|\/+$/gu, "");

const ProjectPath = Schema.String.pipe(
  Schema.decodeTo(
    Schema.String.check(Schema.isPattern(/^\S+$/u)),
    SchemaTransformation.transform({ decode: trimSlashes, encode: (path) => path }),
  ),
  Schema.brand("Gitlab.ProjectPath"),
);

const BareProjectPath = Schema.String.check(
  Schema.isPattern(/\//u),
  Schema.isPattern(/^[^\\]+$/u),
).pipe(Schema.decodeTo(ProjectPath));

type ParsedTarget = Data.TaggedEnum<{
  Project: { readonly project: typeof ProjectPath.Type };
  Commit: { readonly project: typeof ProjectPath.Type; readonly sha: typeof CommitSha.Type };
  MergeRequest: { readonly project: typeof ProjectPath.Type; readonly iid: typeof PositiveId.Type };
  Issue: { readonly project: typeof ProjectPath.Type; readonly iid: typeof PositiveId.Type };
  Pipeline: { readonly project: typeof ProjectPath.Type; readonly id: typeof PositiveId.Type };
  Job: { readonly project: typeof ProjectPath.Type; readonly id: typeof PositiveId.Type };
}>;

const Target = Data.taggedEnum<ParsedTarget>();

type TargetTag = ParsedTarget["_tag"];

const labels: Readonly<Record<TargetTag, string>> = {
  Project: "a project path",
  Commit: "a commit link",
  MergeRequest: "a merge request link",
  Issue: "an issue link",
  Pipeline: "a pipeline link",
  Job: "a job link",
};

const decodeUri = (value: string): string | undefined => {
  try {
    return decodeURIComponent(value);
  } catch {
    return undefined;
  }
};

interface ParseContext {
  readonly name: string;
  readonly takes: string;
}

const parser = (context: ParseContext, input: string) => {
  const invalid = (cause?: Schema.SchemaError): Rejected => {
    const message = `Target "${input}" is not valid for ${context.name}. It takes ${context.takes}.`;

    return Rejected.make(cause === undefined ? { message } : { message, cause });
  };

  const decodeWith =
    <A>(schema: Schema.Codec<A, string>) =>
    (value: string) =>
      Schema.decodeResult(schema)(value).pipe(Result.mapError(invalid));

  return {
    invalid,
    uri: (value: string) => Result.fromNullishOr(decodeUri(value), () => invalid()),
    project: decodeWith(ProjectPath),
    bareProject: decodeWith(BareProjectPath),
    id: decodeWith(PositiveIdFromString),
    sha: (value: string) =>
      Schema.decodeResult(CommitSha)(value).pipe(
        Result.mapError((cause) =>
          Rejected.make({
            cause,
            message: `Target "${input}" needs the full commit SHA, 40 or 64 hex characters.`,
          }),
        ),
      ),
  };
};

type Parser = ReturnType<typeof parser>;

const fromPath = (path: string, parse: Parser): Result.Result<ParsedTarget, Rejected> =>
  Result.gen(function* parsePath() {
    const decoded = yield* parse.uri(path);
    const marker = String.indexOf("/-/")(decoded);

    if (Option.isNone(marker)) {
      return Target.Project({ project: yield* parse.project(decoded) });
    }

    const project = yield* parse.project(String.slice(0, marker.value)(decoded));
    const [kind, id] = String.split(trimSlashes(String.slice(marker.value + 3)(decoded)), "/");

    if (id === undefined) {
      return yield* Result.fail(parse.invalid());
    }

    if (kind === "commit") {
      return Target.Commit({ project, sha: yield* parse.sha(id) });
    }

    const number = yield* parse.id(id);

    switch (kind) {
      case "merge_requests": {
        return Target.MergeRequest({ project, iid: number });
      }

      case "issues":
      case "work_items": {
        return Target.Issue({ project, iid: number });
      }

      case "pipelines": {
        return Target.Pipeline({ project, id: number });
      }

      case "jobs": {
        return Target.Job({ project, id: number });
      }

      default: {
        return yield* Result.fail(parse.invalid());
      }
    }
  });

const fromShorthand = (value: string, parse: Parser): Result.Result<ParsedTarget, Rejected> =>
  Result.gen(function* parseShorthand() {
    const decoded = yield* parse.uri(value);

    if (/^[^!#@]+[!#@]$/u.test(decoded)) {
      return yield* Result.fail(
        Rejected.make({ message: `Target "${value}" needs an iid or sha after the !, # or @.` }),
      );
    }

    const groups = /^(?<rawProject>[^!#@]+)(?<separator>[!#@])(?<rest>[^!#@]+)$/u.exec(
      decoded,
    )?.groups;

    if (groups === undefined) {
      return Target.Project({ project: yield* parse.bareProject(decoded) });
    }

    const { rawProject = "", separator = "", rest = "" } = groups;
    const project = yield* parse.project(rawProject);

    if (separator === "@") {
      return Target.Commit({ project, sha: yield* parse.sha(rest) });
    }

    const number = yield* parse.id(rest);

    return separator === "!"
      ? Target.MergeRequest({ project, iid: number })
      : Target.Issue({ project, iid: number });
  });

const parseTarget = (
  target: string,
  host: string,
  context: ParseContext,
): Result.Result<ParsedTarget, Rejected> => {
  const value = String.trim(target);

  if (/^https?:\/\//iu.test(value)) {
    const url = URL.parse(value);

    if (url === null) {
      return Result.fail(parser(context, target).invalid());
    }

    if (String.toLowerCase(url.host) !== String.toLowerCase(host)) {
      return Result.fail(
        Rejected.make({
          message: `Target ${url.href} is on ${url.host}; this server reads GitLab on ${host}.`,
        }),
      );
    }

    return fromPath(url.pathname, parser(context, target));
  }

  if (/^[a-zA-Z][a-zA-Z0-9+.-]*:/u.test(value) || String.startsWith("//")(value)) {
    return Result.fail(
      Rejected.make({
        message: `Target "${target}" must be an http or https link, a project path, or a shorthand. ${context.name} takes ${context.takes}.`,
      }),
    );
  }

  return String.includes("/-/")(value)
    ? fromPath(value, parser(context, target))
    : fromShorthand(value, parser(context, value));
};

const IdResponse = Schema.Struct({ id: PositiveId });

const CommitResponse = Schema.Struct({ id: CommitSha });

const NoteableResponse = Schema.Struct({ id: PositiveId, project_id: PositiveId });

const read = <A>(
  client: GitlabClient.Interface,
  schema: Schema.Decoder<A>,
  path: string,
  label: string,
): Effect.Effect<A, SourceError> =>
  client
    .get({ path })
    .pipe(
      Effect.flatMap((body) =>
        Schema.decodeEffect(schema)(body).pipe(
          Effect.mapError((cause) =>
            Unavailable.make({ cause, message: `GitLab returned an unexpected ${label} response` }),
          ),
        ),
      ),
    );

const projectPath = (project: typeof ProjectPath.Type, rest: string): string =>
  `/projects/${encodeURIComponent(project)}/${rest}`;

type Resolver<K extends TargetTag> = (
  target: TargetByTag[K],
  client: GitlabClient.Interface,
) => Effect.Effect<Schema.JsonObject, SourceError>;

type TargetByTag = { [K in TargetTag]: Data.TaggedEnum.Value<ParsedTarget, K> };

interface EventTarget {
  readonly takes: (host: string) => string;
  readonly description: (host: string) => string;
  readonly resolve: { readonly [K in TargetTag]?: Resolver<K> };
}

const noteable =
  (noteableType: typeof NoteableType.Type, collection: string, label: string) =>
  (
    target: { readonly project: typeof ProjectPath.Type; readonly iid: typeof PositiveId.Type },
    client: GitlabClient.Interface,
  ) =>
    read(
      client,
      NoteableResponse,
      projectPath(target.project, `${collection}/${target.iid}`),
      label,
    ).pipe(
      Effect.map((value) => ({
        projectId: value.project_id,
        noteableType,
        noteableId: value.id,
        noteableIid: target.iid,
      })),
    );

const mergeRequestTarget = (host: string): string =>
  `A merge request link such as https://${host}/group/project/-/merge_requests/123, or the shorthand group/project!123.`;

const mergeRequest: EventTarget = {
  takes: () => "a merge request link, or the shorthand group/project!123",
  description: mergeRequestTarget,
  resolve: {
    MergeRequest: (target, client) =>
      read(
        client,
        IdResponse,
        projectPath(target.project, `merge_requests/${target.iid}`),
        "merge request",
      ).pipe(Effect.map((value) => ({ issuableId: `gid://gitlab/MergeRequest/${value.id}` }))),
  },
};

type EventTargets = Readonly<Record<string, EventTarget>>;

const events = {
  ciPipelineStatusesUpdated: {
    takes: (host) =>
      `a project path such as group/project, a project link such as https://${host}/group/project, or a commit link such as https://${host}/group/project/-/commit/<full sha>`,
    description: (host) =>
      `A project path such as group/project, or a project link such as https://${host}/group/project, follows every pipeline in the project. A commit link such as https://${host}/group/project/-/commit/<full sha>, or the shorthand group/project@<full sha>, follows that commit's pipelines.`,
    resolve: {
      Project: (target, client) =>
        read(client, IdResponse, `/projects/${encodeURIComponent(target.project)}`, "project").pipe(
          Effect.as({ projectFullPath: target.project }),
        ),
      Commit: (target, client) =>
        read(
          client,
          CommitResponse,
          projectPath(target.project, `repository/commits/${target.sha}`),
          "commit",
        ).pipe(
          Effect.map((value) => ({
            projectFullPath: target.project,
            sha: value.id,
          })),
        ),
    },
  },
  ciPipelineStatusUpdated: {
    takes: (host) => `a pipeline link such as https://${host}/group/project/-/pipelines/123`,
    description: (host) => `A pipeline link such as https://${host}/group/project/-/pipelines/123.`,
    resolve: {
      Pipeline: (target, client) =>
        read(
          client,
          IdResponse,
          projectPath(target.project, `pipelines/${target.id}`),
          "pipeline",
        ).pipe(Effect.map((value) => ({ pipelineId: `gid://gitlab/Ci::Pipeline/${value.id}` }))),
    },
  },
  ciJobStatusUpdated: {
    takes: (host) => `a job link such as https://${host}/group/project/-/jobs/123`,
    description: (host) => `A job link such as https://${host}/group/project/-/jobs/123.`,
    resolve: {
      Job: (target, client) =>
        read(client, IdResponse, projectPath(target.project, `jobs/${target.id}`), "job").pipe(
          Effect.map((value) => ({ jobId: `gid://gitlab/Ci::Build/${value.id}` })),
        ),
    },
  },
  mergeRequestMergeStatusUpdated: mergeRequest,
  "noteable.notes_changed": {
    takes: () =>
      "a merge request link, an issue link, the shorthand group/project!123, or the shorthand group/project#123",
    description: () =>
      `A merge request or issue link, or a shorthand such as group/project!123 or group/project#123. An issue also works as a work item link under /-/work_items/.`,
    resolve: {
      MergeRequest: noteable("merge_request", "merge_requests", "merge request"),
      Issue: noteable("issue", "issues", "issue"),
    },
  },
} satisfies EventTargets;

export type TargetSupport = NonNullable<EventType["target"]>;

export const targetFor = (options: {
  readonly event: string;
  readonly host: string;
  readonly client: GitlabClient.Interface;
}): TargetSupport | undefined => {
  const entry = Option.getOrUndefined(Record.get<string, EventTarget>(events, options.event));

  if (entry === undefined) {
    return undefined;
  }

  const name = `gitlab.${options.event}`;
  const context: ParseContext = { name, takes: entry.takes(options.host) };

  const dispatch = <K extends TargetTag>(tag: K, target: TargetByTag[K]) =>
    entry.resolve[tag]?.(target, options.client);

  return {
    description: entry.description(options.host),
    resolve: (value) =>
      parseTarget(value, options.host, context).pipe(
        Effect.fromResult,
        Effect.flatMap(
          (target) =>
            dispatch(target._tag, target) ??
            Effect.fail(
              Rejected.make({
                message: `${name} takes ${context.takes}, not ${labels[target._tag]}.`,
              }),
            ),
        ),
      ),
  };
};
