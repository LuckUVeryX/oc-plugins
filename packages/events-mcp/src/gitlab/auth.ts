import { Config, Context, Duration, Effect, Exit, Layer } from "effect";
import { HttpClient } from "effect/http";

import { type SourceError } from "../source/contract.ts";
import { resolveToken, validate, type GitlabIdentity } from "./token.ts";

export interface Interface {
  readonly host: string;
  readonly identity: Effect.Effect<GitlabIdentity, SourceError>;
}

export class Service extends Context.Service<Service, Interface>()("@events-mcp/GitlabAuth") {}

export const layer = Layer.effect(
  Service,
  Effect.gen(function* () {
    const http = yield* HttpClient.HttpClient;
    const host = yield* Config.String("GITLAB_HOST").pipe(
      Config.withDefault("gitlab.com"),
      Effect.orDie,
    );
    if (host.trim() === "") return yield* Effect.die(new Error("GITLAB_HOST must not be empty"));
    const token = yield* resolveToken(host);
    const identity = yield* Effect.cachedWithTTL(
      validate({ host, token }).pipe(Effect.provideService(HttpClient.HttpClient, http)),
      (exit) => (Exit.isSuccess(exit) ? Duration.infinity : Duration.zero),
    );
    return Service.of({ host, identity });
  }),
);

export * as GitlabAuth from "./auth.ts";
