#!/usr/bin/env bun
import * as Config from "effect/Config";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Str from "effect/String";

const labels = { ok: "ok  ", warn: "warn", fail: "FAIL", skip: "skip" };

const counts = { ok: 0, warn: 0, fail: 0, skip: 0 };

const record = Effect.fn("Target.record")(function* record(
  kind: keyof typeof labels,
  name: string,
  detail: string,
) {
  counts[kind] += 1;
  yield* Console.log(`${labels[kind]}  ${Str.padEnd(16)(name)} ${detail}`);
});

const env = (name: string) =>
  Config.String(name).pipe(Config.withDefault(""), Config.map(Str.trim));

const gitlab = Config.all({
  host: env("VERIFY_GITLAB_HOST"),
  project: env("VERIFY_GITLAB_PROJECT"),
  ref: env("VERIFY_GITLAB_REF"),
});

const wantCodex = process.argv.includes("--codex");

const run = (command: string[]) =>
  Effect.try({
    try: () => {
      const result = Bun.spawnSync(command, { stdout: "pipe", stderr: "pipe" });

      return {
        code: result.exitCode,
        out: Str.trim(result.stdout.toString()),
        err: Str.trim(result.stderr.toString()),
      };
    },
    catch: () => "not found",
  }).pipe(Effect.orElseSucceed(() => ({ code: 127, out: "", err: "not found" })));

const decodeRunValue = (text: string) => {
  const match = /^GITLAB_TOKEN='(?<token>(?:[^']|'\\'')*)'$/mu.exec(text);

  return Str.replaceAll("'\\''", "'")(match?.groups?.["token"] ?? "");
};

export const runToken = Effect.gen(function* runToken() {
  const given = yield* env("GITLAB_TOKEN");

  if (given !== "") {
    return given;
  }

  const dir = yield* env("VERIFY_RUN_DIR");

  if (dir === "") {
    return "";
  }

  return yield* Effect.tryPromise({
    try: () => Bun.file(`${dir}/bin/env`).text(),
    catch: () => "RunCredentialsUnavailable",
  }).pipe(
    Effect.map(decodeRunValue),
    Effect.orElseSucceed(() => ""),
  );
});

const token = Effect.fn("Target.token")(function* token(host: string) {
  const given = yield* runToken;

  if (given !== "") {
    return given;
  }

  const glab = yield* run(["glab", "config", "get", "token", "--host", host]);

  return glab.code === 0 ? glab.out : "";
});

const scalar = Schema.Union([Schema.String, Schema.Finite]);

const field = Schema.String.pipe(Schema.NullOr, Schema.optionalKey);

const userJson = Schema.fromJsonString(Schema.Struct({ id: scalar, username: Schema.String }));

const projectJson = Schema.fromJsonString(
  Schema.Struct({ id: scalar, path_with_namespace: field, default_branch: field }),
);

const branchJson = Schema.fromJsonString(
  Schema.Struct({ commit: Schema.Struct({ short_id: field }) }),
);

const pipelineSchema = Schema.Struct({
  id: scalar,
  status: field,
  ref: field,
  sha: field,
  web_url: field,
});

const pipelineJson = Schema.fromJsonString(pipelineSchema);

const authJson = Schema.fromJsonString(
  Schema.Struct({
    tenant_access_token: field,
    code: Schema.optionalKey(scalar),
    expire: Schema.optionalKey(scalar),
  }),
);

const chatJson = Schema.fromJsonString(
  Schema.Struct({ code: scalar, data: Schema.optionalKey(Schema.Struct({ chat_mode: field })) }),
);

const request = Effect.fn("Target.request")(function* request<
  S extends Schema.Codec<unknown, string>,
>(input: HttpClientRequest.HttpClientRequest, schema: S) {
  const response = yield* HttpClient.execute(input);
  const text = yield* response.text;

  return {
    status: response.status,
    text,
    body: Option.getOrUndefined(Schema.decodeOption(schema)(text)),
  };
});

const client = (host: string, secret: string) => {
  const headers = { "PRIVATE-TOKEN": secret, "content-type": "application/json" };
  const base = `https://${host}/api/v4`;

  return {
    get: <S extends Schema.Codec<unknown, string>>(path: string, schema: S) =>
      request(HttpClientRequest.get(`${base}${path}`, { headers }), schema),
    pipeline: (id: string, ref: string) =>
      HttpClientRequest.post(`${base}/projects/${id}/pipeline`, { headers }).pipe(
        HttpClientRequest.bodyJson({ ref }),
        Effect.flatMap((input) => request(input, pipelineJson)),
      ),
  };
};

const exists = (path: string) =>
  Effect.tryPromise({
    try: () => Bun.file(path).stat(),
    catch: () => "PathUnavailable",
  }).pipe(Effect.isSuccess);

const checkLayout = Effect.fn("Target.checkLayout")(function* checkLayout() {
  const home = yield* env("VERIFY_HOME");
  const codexHome = yield* env("VERIFY_CODEX_HOME");
  const hubDir = yield* env("EVENTS_MCP_HUB_DIR");
  const runDir = yield* env("VERIFY_RUN_DIR");
  const runRoot = Str.replace(/\/+$/u, "")(runDir);

  if (hubDir === "") {
    yield* record(
      "fail",
      "hub dir",
      'EVENTS_MCP_HUB_DIR is empty; run eval "$(scripts/run.sh init)"',
    );
  } else if (!Str.startsWith("/tmp/verify-events-mcp/")(hubDir)) {
    yield* record("fail", "hub dir", `${hubDir} is outside /tmp/verify-events-mcp`);
  } else if (runDir !== "" && hubDir !== `${runRoot}/hub`) {
    yield* record("fail", "hub dir", `${hubDir} is not the run hub ${runRoot}/hub`);
  } else {
    yield* record("ok", "hub dir", hubDir);
  }

  for (const [name, dir] of [
    ["run home", home],
    ["codex home", codexHome],
    ["work dir", yield* env("VERIFY_WORK")],
  ] as const) {
    if (dir === "") {
      yield* record("warn", name, 'not set; run eval "$(scripts/run.sh init)"');
    } else if (yield* exists(dir)) {
      yield* record("ok", name, dir);
    } else {
      yield* record("fail", name, `${dir} does not exist`);
    }
  }

  const claudeAuth = `${home}/.claude/.credentials.json`;

  if (home === "") {
    yield* record("skip", "claude auth", "no run home");
  } else if (yield* exists(claudeAuth)) {
    yield* record("ok", "claude auth", "credentials copied into the run home");
  } else {
    yield* record("warn", "claude auth", "no copied credentials; the Claude feature cannot start");
  }

  const codexAuth = `${codexHome}/auth.json`;

  if (codexHome === "") {
    yield* record(
      wantCodex ? "fail" : "skip",
      "codex auth",
      "no codex home; run eval of run.sh init",
    );
  } else if (yield* exists(codexAuth)) {
    yield* record("ok", "codex auth", "auth.json copied into the run home");
  } else if (wantCodex) {
    yield* record(
      "fail",
      "codex auth",
      `no ${codexAuth}; fix: cp ~/.codex/auth.json '${codexAuth}' && chmod 600 '${codexAuth}'`,
    );
  } else {
    yield* record(
      "warn",
      "codex auth",
      "no auth.json; the Codex feature cannot start (doctor --codex requires it)",
    );
  }

  const socket = yield* env("VERIFY_TMUX_SOCKET");
  const expectedSocket = runDir === "" ? "" : `verify-${Str.replace(/^.*\//u, "")(runRoot)}`;

  if (socket === "") {
    yield* record("warn", "tmux socket", 'not set; run eval "$(scripts/run.sh init)"');
  } else if (expectedSocket !== "" && socket !== expectedSocket) {
    yield* record("fail", "tmux socket", `${socket} is not this run socket ${expectedSocket}`);
  } else if (Str.startsWith("verify-")(socket)) {
    yield* record("ok", "tmux socket", socket);
  } else {
    yield* record(
      "fail",
      "tmux socket",
      `${socket} is not a run socket; a shared socket lets one run kill another`,
    );
  }
});

const checkTools = Effect.fn("Target.checkTools")(function* checkTools() {
  const bun = yield* run(["bun", "--version"]);
  yield* record(
    Str.startsWith("1.4.")(bun.out) ? "ok" : "warn",
    "bun",
    bun.out === "" ? bun.err : bun.out,
  );
  const tmux = yield* run(["tmux", "-V"]);
  yield* record(tmux.code === 0 ? "ok" : "fail", "tmux", tmux.out === "" ? tmux.err : tmux.out);
  const claude = yield* run(["claude", "--version"]);
  yield* record(
    Str.startsWith("2.1.")(claude.out) ? "ok" : "warn",
    "claude",
    claude.out === "" ? claude.err : claude.out,
  );
  const codex = yield* run(["codex", "--version"]);
  yield* record(
    Str.includes("0.171.")(codex.out) ? "ok" : "warn",
    "codex",
    codex.out === "" ? codex.err : codex.out,
  );
});

const checkGitlab = Effect.fn("Target.checkGitlab")(function* checkGitlab() {
  const { host, project, ref } = yield* gitlab;

  if (!/^[A-Za-z0-9.-]+(?::[0-9]+)?$/u.test(host)) {
    yield* record("fail", "gitlab host", `VERIFY_GITLAB_HOST must be a bare host, got "${host}"`);

    return;
  }

  yield* record("ok", "gitlab host", host);

  if (!/^[^/\s]+(?:\/[^/\s]+)+$/u.test(project)) {
    yield* record(
      "fail",
      "gitlab project",
      `VERIFY_GITLAB_PROJECT must be a full path, got "${project}"`,
    );

    return;
  }

  if (ref === "" || /\s/u.test(ref)) {
    yield* record("fail", "gitlab ref", "VERIFY_GITLAB_REF must be a branch or tag");

    return;
  }

  const secret = yield* token(host);

  if (secret === "") {
    yield* record("fail", "gitlab token", "set GITLAB_TOKEN or authenticate glab for this host");

    return;
  }

  const api = client(host, secret);
  const user = yield* api.get("/user", userJson);
  const who = user.body;

  if (user.status !== 200 || who === undefined) {
    yield* record(
      "fail",
      "gitlab token",
      `GET /user returned ${user.status}; the token is not valid`,
    );

    return;
  }

  yield* record("ok", "gitlab token", `user ${who.id} ${who.username}`);

  const encoded = encodeURIComponent(project);
  const found = yield* api.get(`/projects/${encoded}`, projectJson);
  const info = found.body;

  if (found.status !== 200 || info === undefined) {
    yield* record("fail", "gitlab project", `GET /projects/${project} returned ${found.status}`);

    return;
  }

  const path = info.path_with_namespace ?? "";
  const id = String(info.id);

  if (Str.toLowerCase(path) !== Str.toLowerCase(project)) {
    yield* record("fail", "gitlab project", `resolved ${path}, expected ${project}`);

    return;
  }

  yield* record("ok", "gitlab project", `${path} (id ${id}, default ${info.default_branch})`);

  const branch = yield* api.get(
    `/projects/${id}/repository/branches/${encodeURIComponent(ref)}`,
    branchJson,
  );

  if (branch.status === 200) {
    const commit = branch.body?.commit;
    yield* record("ok", "gitlab ref", `${ref} is a branch at ${commit?.short_id ?? "?"}`);

    return;
  }

  const tag = yield* api.get(
    `/projects/${id}/repository/tags/${encodeURIComponent(ref)}`,
    Schema.String,
  );

  if (tag.status === 200) {
    yield* record("ok", "gitlab ref", `${ref} is a tag`);

    return;
  }

  yield* record("fail", "gitlab ref", `${ref} is not a branch or tag of ${project}`);
});

const checkLark = Effect.fn("Target.checkLark")(function* checkLark() {
  const larkId = yield* env("VERIFY_LARK_APP_ID");
  const larkSecret = yield* env("VERIFY_LARK_APP_SECRET");
  const larkChat = yield* env("VERIFY_LARK_CHAT_ID");

  const wantLark =
    process.argv.includes("--all") || larkId !== "" || larkSecret !== "" || larkChat !== "";

  if (!wantLark) {
    yield* record("skip", "lark", "no VERIFY_LARK_* set; pass --all to require it");

    return;
  }

  if (!/^cli_[0-9a-fA-F]{16}$/u.test(larkId)) {
    yield* record("fail", "lark app id", "VERIFY_LARK_APP_ID must be cli_ and 16 hex characters");

    return;
  }

  if (larkSecret === "") {
    yield* record("fail", "lark secret", "VERIFY_LARK_APP_SECRET is empty");

    return;
  }

  if (!/^oc_[A-Za-z0-9]+$/u.test(larkChat)) {
    yield* record("fail", "lark chat", "VERIFY_LARK_CHAT_ID must be a chat id starting with oc_");

    return;
  }

  const auth = yield* HttpClientRequest.post(
    "https://open.larksuite.com/open-apis/auth/v3/tenant_access_token/internal",
  ).pipe(
    HttpClientRequest.bodyJson({ app_id: larkId, app_secret: larkSecret }),
    Effect.flatMap((input) => request(input, authJson)),
  );

  const authBody = auth.body;
  const tenant = authBody?.tenant_access_token ?? "";

  if (auth.status !== 200 || tenant === "") {
    yield* record(
      "fail",
      "lark app id",
      `token request returned ${auth.status} code ${authBody?.code}`,
    );

    return;
  }

  yield* record("ok", "lark app id", larkId);
  yield* record("ok", "lark secret", `accepted, token expires in ${authBody?.expire ?? "?"}s`);

  yield* checkChat(larkChat, tenant);
});

const checkChat = Effect.fn("Target.checkChat")(function* checkChat(
  larkChat: string,
  tenant: string,
) {
  const chat = yield* request(
    HttpClientRequest.get(
      `https://open.larksuite.com/open-apis/im/v1/chats/${encodeURIComponent(larkChat)}`,
      { headers: { authorization: `Bearer ${tenant}` } },
    ),
    chatJson,
  );

  const chatBody = chat.body;
  const data = chatBody?.data;
  const code = String(chatBody?.code ?? "");

  if (chat.status !== 200 || code !== "0" || data === undefined) {
    yield* record("fail", "lark chat", `GET chat returned ${chat.status} code ${code}`);

    return;
  }

  const mode = data.chat_mode ?? "unknown";
  yield* record(
    mode === "p2p" ? "ok" : "warn",
    "lark chat",
    `${larkChat} is a ${mode} chat${mode === "p2p" ? "" : "; the proof expects a p2p chat with the bot"}`,
  );
});

const doctor = Effect.fn("Target.doctor")(function* doctor() {
  yield* checkLayout();
  yield* checkTools();
  yield* checkGitlab();
  yield* checkLark();
  yield* Console.log(
    `\ndoctor: ${counts.ok} ok, ${counts.warn} warnings, ${counts.fail} failures, ${counts.skip} skipped`,
  );

  return counts.fail > 0 ? 1 : 0;
});

const trigger = Effect.fn("Target.trigger")(function* trigger() {
  const { host, project, ref } = yield* gitlab;

  if (host === "" || project === "" || ref === "") {
    yield* Console.error(
      "trigger: set VERIFY_GITLAB_HOST, VERIFY_GITLAB_PROJECT, and VERIFY_GITLAB_REF",
    );

    return 2;
  }

  const secret = yield* token(host);

  if (secret === "") {
    yield* Console.error("trigger: set GITLAB_TOKEN or authenticate glab for this host");

    return 2;
  }

  const api = client(host, secret);
  const found = yield* api.get(`/projects/${encodeURIComponent(project)}`, projectJson);

  if (found.status !== 200 || found.body === undefined) {
    yield* Console.error(`trigger: cannot read ${project} (${found.status})`);

    return 1;
  }

  const created = yield* api.pipeline(String(found.body.id), ref);
  const pipeline = created.body;

  if (created.status >= 300 || pipeline === undefined) {
    yield* Console.error(
      `trigger: create pipeline returned ${created.status} ${Str.slice(0, 300)(created.text)}`,
    );

    return 1;
  }

  const output = yield* Schema.encodeEffect(Schema.fromJsonString(pipelineSchema, { space: 2 }))({
    ...pipeline,
    id: String(pipeline.id),
  });

  yield* Console.log(output);

  return 0;
});

const main = Effect.gen(function* main() {
  const command = process.argv[2] ?? "doctor";

  if (command === "doctor") {
    return yield* doctor();
  }

  if (command === "trigger") {
    return yield* trigger();
  }

  yield* Console.error("usage: target.ts doctor [--all] [--codex] | trigger");

  return 2;
});

const program = Effect.gen(function* program() {
  const services = yield* Layer.build(FetchHttpClient.layer);

  return yield* Effect.provideContext(main, services);
});

if (import.meta.main) {
  process.exitCode = await program.pipe(
    Effect.scoped,
    Effect.catch((error) => Console.error(`target: ${error._tag}`).pipe(Effect.as(1))),
    Effect.runPromise,
  );
}
