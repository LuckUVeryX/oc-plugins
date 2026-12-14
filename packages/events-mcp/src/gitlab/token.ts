import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { Config, Effect, Redacted, Schema } from "effect";
import { HttpClient, HttpClientRequest, HttpClientResponse } from "effect/http";
import { Rejected, Secret, Unavailable } from "../source/contract.ts";

export interface GitlabIdentity {
  readonly token: Redacted.Redacted<string>;
  readonly userId: number;
  readonly username: string;
}

const exec = promisify(execFile);

export const resolveToken = (host: string) =>
  Config.schema(Secret, "GITLAB_TOKEN").pipe(
    Effect.catch((missing) =>
      Effect.tryPromise((signal) =>
        exec("glab", ["config", "get", "token", "--host", host], { signal, timeout: 2_000 }),
      ).pipe(
        Effect.flatMap(({ stdout }) => Schema.decodeUnknownEffect(Secret)(stdout)),
        Effect.mapError(() => missing),
      ),
    ),
  );

const UserResponse = Schema.Struct({
  id: Schema.Finite,
  username: Schema.String,
});

export const validate = Effect.fn("GitlabToken.validate")(function* (input: {
  readonly host: string;
  readonly token: Redacted.Redacted<string>;
}) {
  const request = HttpClientRequest.get(`https://${input.host}/api/v4/user`).pipe(
    HttpClientRequest.bearerToken(Redacted.value(input.token)),
    HttpClientRequest.acceptJson,
  );
  const response = yield* HttpClient.execute(request).pipe(
    Effect.mapError(
      () =>
        new Unavailable({
          message: `Could not reach https://${input.host}/api/v4/user to validate the GitLab token`,
        }),
    ),
  );
  if (response.status !== 200)
    return yield* response.status === 401 || response.status === 403
      ? new Rejected({
          message: `GitLab rejected the token for ${input.host} (HTTP ${response.status})`,
        })
      : new Unavailable({
          message: `GitLab could not validate the token for ${input.host} (HTTP ${response.status})`,
        });
  const user = yield* HttpClientResponse.schemaBodyJson(UserResponse)(response).pipe(
    Effect.mapError(
      () =>
        new Unavailable({
          message: `GitLab returned an unexpected user response for ${input.host}`,
        }),
    ),
  );
  return { token: input.token, userId: user.id, username: user.username };
});
