import * as Config from "effect/Config";
import * as Effect from "effect/Effect";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";

import { Rejected, Secret, Unavailable } from "../source/contract.ts";

export interface GitlabIdentity {
  readonly token: Redacted.Redacted;
  readonly userId: number;
  readonly username: string;
}

const glabToken = Effect.fn("GitlabToken.glab")(function* readConfig(
  host: string,
  failure: Config.ConfigError,
) {
  const child = yield* Effect.acquireRelease(
    Effect.try({
      try: () =>
        Bun.spawn(["glab", "config", "get", "token", "--host", host], {
          stdin: "ignore",
          stdout: "pipe",
          stderr: "ignore",
          maxBuffer: 1024 * 1024,
        }),
      catch: () => failure,
    }),
    (process) =>
      Effect.sync(() => {
        if (process.exitCode === null) {
          process.kill();
        }
      }),
  );

  const stdout = yield* Effect.tryPromise({
    try: () => new Response(child.stdout).text(),
    catch: () => failure,
  });

  const code = yield* Effect.tryPromise({
    try: () => child.exited,
    catch: () => failure,
  });

  if (code !== 0) {
    return yield* Effect.fail(failure);
  }

  return yield* Schema.decodeEffect(Secret)(stdout);
}, Effect.scoped);

export const resolveToken = (host: string) =>
  Config.schema(Secret, "GITLAB_TOKEN").pipe(
    Effect.matchEffect({
      onSuccess: Effect.succeed,
      onFailure: (failure) =>
        glabToken(host, failure).pipe(
          Effect.timeout("2 seconds"),
          Effect.mapError(() => failure),
        ),
    }),
  );

const UserResponse = Schema.Struct({
  id: Schema.Finite,
  username: Schema.String,
});

export const validate = Effect.fn("GitlabToken.validate")(function* validate(input: {
  readonly host: string;
  readonly token: Redacted.Redacted;
}) {
  const request = HttpClientRequest.get(`https://${input.host}/api/v4/user`).pipe(
    HttpClientRequest.bearerToken(Redacted.value(input.token)),
    HttpClientRequest.acceptJson,
  );

  const response = yield* HttpClient.execute(request).pipe(
    Effect.mapError((cause) =>
      Unavailable.make({
        cause,
        message: `Could not reach https://${input.host}/api/v4/user to validate the GitLab token`,
      }),
    ),
  );

  if (response.status !== 200) {
    return yield* response.status === 401 || response.status === 403
      ? Rejected.make({
          message: `GitLab rejected the token for ${input.host} (HTTP ${response.status})`,
        })
      : Unavailable.make({
          message: `GitLab could not validate the token for ${input.host} (HTTP ${response.status})`,
        });
  }

  const user = yield* HttpClientResponse.schemaBodyJson(UserResponse)(response).pipe(
    Effect.mapError((cause) =>
      Unavailable.make({
        cause,
        message: `GitLab returned an unexpected user response for ${input.host}`,
      }),
    ),
  );

  return { token: input.token, userId: user.id, username: user.username };
});
