import * as Config from "effect/Config";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as String from "effect/String";
import * as SynchronizedRef from "effect/SynchronizedRef";

import type { SourceError } from "../source/contract.ts";
import { resolveToken, validate } from "./token.ts";
import type { GitlabIdentity } from "./token.ts";

export interface Interface {
  readonly host: string;
  readonly identity: Effect.Effect<GitlabIdentity, SourceError>;
}

export class Service extends Context.Service<Service, Interface>()(
  "@luckuveryx/events-mcp/gitlab/auth/Service",
) {}

const transport = HttpClient.HttpClient.pipe(
  Effect.serviceOption,
  Effect.map(
    Option.match({
      onNone: () => FetchHttpClient.layer,
      onSome: (http) => Layer.succeed(HttpClient.HttpClient, http),
    }),
  ),
  Layer.unwrap,
);

export const layer = Layer.effect(
  Service,
  Effect.gen(function* layer() {
    const http = yield* HttpClient.HttpClient;

    const host = yield* Config.String("GITLAB_HOST").pipe(
      Config.withDefault("gitlab.com"),
      Effect.orDie,
    );

    if (String.trim(host) === "") {
      return yield* Effect.die(new Error("GITLAB_HOST must not be empty"));
    }

    const token = yield* resolveToken(host);

    const cached = yield* SynchronizedRef.make(Option.none<GitlabIdentity>());

    const check = validate({ host, token }).pipe(
      Effect.provideService(HttpClient.HttpClient, http),
    );

    const identity = SynchronizedRef.modifyEffect(cached, (current) =>
      current.pipe(
        Option.match({ onNone: () => check, onSome: Effect.succeed }),
        Effect.map((user) => [user, Option.some(user)] as const),
      ),
    );

    return Service.of({ host, identity });
  }),
).pipe(Layer.provide(transport));

export const GitlabAuth = { Service, layer };
