import { strict as assert } from "node:assert";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";

import * as BunFileSystem from "@effect/platform-bun/BunFileSystem";
import * as BunRuntime from "@effect/platform-bun/BunRuntime";
import { pipe } from "effect";
import * as Array from "effect/Array";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as JsonSchema from "effect/JsonSchema";
import * as Option from "effect/Option";
import * as Order from "effect/Order";
import * as Predicate from "effect/Predicate";
import * as Record from "effect/Record";
import * as Schema from "effect/Schema";
import * as String from "effect/String";
import { createGenerator } from "ts-json-schema-generator";
import ts from "typescript-sdk-schema";

const input = `${import.meta.dir}/sdk-event-handles.ts`;

const target = new URL("../../packages/events-mcp/src/lark/", import.meta.url);

const output = fileURLToPath(new URL("events.json", target));

const require = createRequire(import.meta.url);

const allowed = [
  "application.bot.menu_v6",
  "drive.notice.comment_add_v1",
  "im.chat.disbanded_v1",
  "im.chat.member.bot.added_v1",
  "im.chat.member.bot.deleted_v1",
  "im.chat.member.user.added_v1",
  "im.chat.member.user.deleted_v1",
  "im.chat.member.user.withdrawn_v1",
  "im.chat.updated_v1",
  "im.message.message_read_v1",
  "im.message.reaction.created_v1",
  "im.message.reaction.deleted_v1",
  "im.message.receive_v1",
  "task.task.update_user_access_v2",
] as const;

const clean = (text: string): string =>
  pipe(
    text,
    String.replaceAll(";;", "\n"),
    String.replaceAll(";- ", "\n- "),
    String.replaceAll(/!\[[^\]]*\]\([^)]*\)/gu, ""),
    String.replaceAll(/[ \t]+$/gmu, ""),
    String.trim,
  );

const overrides: Readonly<Record<string, string>> = {
  "im.chat.member.user.deleted_v1":
    "用户出群\n\n用户主动退出群聊或被移出群聊时触发。只关心某个群时，在代码中比较 chat_id。",
  "im.chat.member.user.withdrawn_v1":
    "撤销拉用户进群\n\n撤销拉用户进群后触发。撤销操作指群内的「撤销邀请」。只关心某个群时，在代码中比较 chat_id。",
  "task.task.update_user_access_v2":
    "任务事件\n\n监听任务创建、删除或变更。需要区分变更类型时，在代码中读取 input.event.data.event_types。",
  "im.message.reaction.deleted_v1":
    "监听表情回复被移除的消息。只关心某条消息时，在代码中比较 message_id。",
};

const inspectSdk = () => {
  const program = ts.createProgram([input], {
    strict: true,
    skipLibCheck: true,
    noErrorTruncation: true,
    types: [],
    module: ts.ModuleKind.NodeNext,
    moduleResolution: ts.ModuleResolutionKind.NodeNext,
    target: ts.ScriptTarget.ES2022,
  });

  const diagnostics = ts.getPreEmitDiagnostics(program);

  if (diagnostics.length > 0) {
    throw new Error(
      ts.formatDiagnosticsWithColorAndContext(diagnostics, {
        getCanonicalFileName: (file) => file,
        getCurrentDirectory: () => ts.sys.getCurrentDirectory(),
        getNewLine: () => "\n",
      }),
    );
  }

  const declaration = Array.findFirst(
    program.getSourceFile(input)?.statements ?? [],
    ts.isTypeAliasDeclaration,
  );

  assert.ok(Option.isSome(declaration), "Missing SDK EventHandles alias");

  const checker = program.getTypeChecker();

  const eventType = checker.getTypeAtLocation(declaration.value);

  const owners = eventType.getSymbol()?.getDeclarations();

  assert.ok(
    owners !== undefined && owners.length > 0,
    "Missing EventHandles interface declaration",
  );

  const declarations = new Set<ts.Node>(owners);

  return pipe(
    allowed,
    Array.map((name) => {
      const member = eventType.getProperty(name);
      assert.ok(
        member &&
          pipe(
            member.getDeclarations() ?? [],
            Array.some((node) => declarations.has(node.parent)),
          ),
        `Missing direct SDK event handle: ${name}`,
      );

      const handler = checker.getNonNullableType(
        checker.getTypeOfSymbolAtLocation(member, declaration.value),
      );

      const signatures = handler.getCallSignatures();
      const parameter = signatures[0]?.parameters[0];
      assert.ok(
        signatures.length === 1 && parameter !== undefined,
        `Expected one callback with a first argument: ${member.name}`,
      );
      const payload = checker.getTypeOfSymbolAtLocation(parameter, declaration.value);

      const description =
        overrides[name] ?? clean(ts.displayPartsToString(member.getDocumentationComment(checker)));

      return {
        name,
        description: description.length === 0 ? undefined : description,
        field: `"${name}": ${checker.typeToString(payload, undefined, ts.TypeFormatFlags.InTypeAlias)};`,
      };
    }),
  );
};

const isJsonArray = (value: Schema.Json): value is Schema.JsonArray => Array.isArray(value);

const isJsonObject = (value: Schema.Json): value is Schema.JsonObject => Predicate.isObject(value);

const rejectImpossible = (value: Schema.Json, path: string): void => {
  if (value === false) {
    throw new Error(`Impossible schema at ${path}`);
  }

  if (isJsonArray(value)) {
    for (const [index, item] of value.entries()) {
      rejectImpossible(item, `${path}[${index}]`);
    }

    return;
  }

  if (!isJsonObject(value)) {
    return;
  }

  for (const [key, child] of Record.toEntries(value)) {
    if (key === "not" && isJsonObject(child) && Record.isEmptyReadonlyRecord(child)) {
      throw new Error(`Impossible schema at ${path}`);
    }

    if (child === false && (key === "additionalProperties" || key === "additionalItems")) {
      continue;
    }

    rejectImpossible(child, `${path}.${key}`);
  }
};

const main = Effect.gen(function* generateSdk() {
  const fs = yield* FileSystem.FileSystem;

  const sdkPackage = yield* Schema.decodeUnknownEffect(Schema.Struct({ version: Schema.String }))(
    require("@larksuiteoapi/node-sdk/package.json"),
  );

  assert.equal(sdkPackage.version, "1.78.0", "Generator requires SDK 1.78.0");
  assert.equal(ts.version, "5.9.3", "Generator requires TypeScript 5.9.3");
  const selected = inspectSdk();

  const fields = pipe(
    selected,
    Array.map((event) => event.field),
  );

  const directory = yield* fs.makeTempDirectoryScoped({
    directory: import.meta.dir,
    prefix: ".sdk-generation-",
  });

  const path = `${directory}/payloads.ts`;
  yield* fs.writeFileString(
    path,
    `export interface SdkEventPayloads {\n${Array.join(fields, "\n")}\n}\n`,
  );

  const generator = createGenerator({
    path,
    tsconfig: `${import.meta.dir}/tsconfig.sdk-generation.json`,
    type: "SdkEventPayloads",
    additionalProperties: true,
    topRef: false,
    skipTypeCheck: false,
  });

  const root = generator.createSchema("SdkEventPayloads");
  const { properties } = root;
  assert.ok(properties, "Missing generated payload schemas");
  assert.deepEqual(Array.sort(Record.keys(properties), Order.String), allowed);

  const events = [];

  for (const { name, description } of selected) {
    const payload: unknown = properties[name];
    assert.ok(Predicate.isObject(payload), `Missing payload schema for ${name}`);

    const draft07 = yield* Schema.decodeUnknownEffect(Schema.JsonObject)(
      root.definitions === undefined
        ? { ...payload }
        : { ...payload, definitions: root.definitions },
    );

    rejectImpossible(draft07, name);

    events.push({ name, description, payloadSchema: JsonSchema.fromSchemaDraft07(draft07).schema });
  }

  const text = `${yield* Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown, { space: 2 }))({
    sdk: "@larksuiteoapi/node-sdk",
    sdkVersion: sdkPackage.version,
    source: "EventHandles direct callback first argument",
    schemaDialect: "https://json-schema.org/draft/2020-12/schema",
    events,
  })}\n`;

  if (process.argv.includes("--check")) {
    const existing = yield* fs.readFileString(output);
    assert.equal(existing, text, "Generated event catalog is out of date");
  } else {
    yield* fs.makeDirectory(fileURLToPath(target), { recursive: true });
    yield* fs.writeFileString(output, text);
  }

  yield* Console.error(`Verified ${events.length} SDK event schemas.`);
});

BunRuntime.runMain(main.pipe(Effect.scoped, Effect.provide(BunFileSystem.layer)));
