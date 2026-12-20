import { Client, Domain } from "@larksuiteoapi/node-sdk";
import { Config, Context, Effect, Layer, Redacted, Schema } from "effect";

import { Secret } from "../source/contract.ts";
import type { GetInput } from "../source/tool.ts";
import type { LarkRequester } from "./get.ts";
import { sdkLogger } from "./sdk-logger.ts";

export interface Interface {
  readonly appId: string;
  readonly appSecret: string;
  readonly request: LarkRequester;
}

export class Service extends Context.Service<Service, Interface>()("@events-mcp/LarkAuth") {}

const AppId = Schema.Trim.check(Schema.isPattern(/^cli_[0-9a-fA-F]{16}$/));

export const layer = Layer.effect(
  Service,
  Effect.gen(function* () {
    const appId = yield* Config.schema(AppId, "LARK_APP_ID");
    const secret = yield* Config.schema(Secret, "LARK_APP_SECRET");
    const config = { appId, appSecret: Redacted.value(secret) };
    const client = new Client({
      ...config,
      domain: Domain.Lark,
      logger: sdkLogger,
    });
    return {
      ...config,
      request: (input: GetInput, signal: AbortSignal) =>
        client.request<unknown>({
          method: "GET",
          url: `https://open.larksuite.com/open-apis${input.path}`,
          params: input.query,
          signal,
        }),
    };
  }),
);

export * as LarkAuth from "./auth.ts";
