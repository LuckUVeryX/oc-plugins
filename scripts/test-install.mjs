import assert from "node:assert/strict";
import { tmpdir } from "node:os";

import * as BunFileSystem from "@effect/platform-bun/BunFileSystem";
import { pipe } from "effect";
import * as Arr from "effect/Array";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Record from "effect/Record";
import * as Schema from "effect/Schema";
import * as Str from "effect/String";
import * as Tuple from "effect/Tuple";

import { ManifestJson, root, workspace } from "./metadata.mjs";

const { forEach } = Effect;

/** @typedef {string | ReadonlyArray<Target> | { readonly [key: string]: Target }} Target */

/** @type {Schema.Codec<Target>} */
const Target = Schema.Union([
  Schema.String,
  Schema.Array(Schema.suspend(() => Target)),
  Schema.Record(
    Schema.String,
    Schema.suspend(() => Target),
  ),
]);

const encodeJson = Schema.encodeEffect(Schema.fromJsonString(Schema.Json));

const isString = Schema.is(Schema.String);

const isTargets = Schema.is(Schema.Array(Target));

/**
 * @param {Target} target
 * @returns {string[]}
 */
const leaves = (target) =>
  isString(target)
    ? [target]
    : pipe(isTargets(target) ? target : Record.values(target), Arr.flatMap(leaves));

const env = pipe(
  process.env,
  Record.filter((_, name) => !Arr.contains(["NODE_PATH", "NODE_OPTIONS", "BUN_OPTIONS"], name)),
);

const InstallError = Schema.TaggedStruct("Install.Verification", {
  message: Schema.String,
  cause: Schema.Unknown,
});

/** @type {<A>(stage: string, task: () => PromiseLike<A>) => Effect.Effect<A, typeof InstallError.Type>} */
const io = (stage, task) =>
  Effect.tryPromise({ try: task, catch: (cause) => InstallError.make({ message: stage, cause }) });

/**
 * @param {string} stage
 * @param {string} cwd
 * @param {string[]} command
 */
const run = (stage, cwd, command) =>
  Effect.try({
    try: () =>
      Bun.spawnSync(command, { cwd, env, stdout: "pipe", stderr: "pipe", timeout: 120_000 }),
    catch: (cause) => InstallError.make({ message: stage, cause }),
  }).pipe(
    Effect.filterOrFail(
      (result) => result.success,
      (result) =>
        InstallError.make({
          message: `${stage}: ${Arr.join(command, " ")} exited ${result.exitCode}\n${result.stdout.toString()}${result.stderr.toString()}`,
          cause: result.signalCode,
        }),
    ),
    Effect.map((result) => result.stdout.toString()),
  );

const main = Effect.gen(function* main() {
  const fs = yield* FileSystem.FileSystem;
  const preferred = yield* fs.exists("/tmp/opencode");

  const temporary = yield* fs.makeTempDirectoryScoped({
    directory: preferred ? "/tmp/opencode" : tmpdir(),
    prefix: "oc-plugins-install-",
  });

  assert.ok(!Str.startsWith(root)(temporary), "Consumers must be outside the workspace");
  const { packages: entries, rootVersion, versions: pins } = yield* workspace;

  const packages = yield* forEach(
    entries,
    ({ manifest, directory, label }) =>
      Effect.gen(function* pack() {
        assert.equal(manifest.version, rootVersion);
        assert.deepEqual(
          manifest.devDependencies ?? {},
          {},
          `${manifest.name}: leaf development tools`,
        );

        for (const versions of [
          manifest.dependencies,
          manifest.peerDependencies,
          manifest.optionalDependencies,
        ]) {
          for (const [name, version] of Record.toEntries(versions ?? {})) {
            assert.match(version, /^\d+\.\d+\.\d+(?:-[\w.-]+)?$/u, `${manifest.name}: ${name}`);
            assert.equal(version, pins.get(name), `${manifest.name}: ${name} pin`);
          }
        }

        const artifact = `${temporary}/${label}.tgz`;
        yield* run(`${manifest.name}: pack`, directory, [
          process.execPath,
          "pm",
          "pack",
          "--ignore-scripts",
          "--filename",
          artifact,
        ]);
        const bytes = yield* fs.readFile(artifact);
        const archive = yield* io(artifact, () => new Bun.Archive(bytes).files());
        assert.ok(
          pipe(
            [...archive.keys()],
            Arr.every((name) => !/(?:^|\/)(?:node_modules|test|tests)(?:\/|$)/u.test(name)),
          ),
          `${manifest.name}: archive contains dependencies or tests`,
        );
        const packed = archive.get("package/package.json");
        assert.ok(packed !== undefined, `${manifest.name}: missing packed manifest`);
        const packedText = yield* io(artifact, () => packed.text());
        const packedManifest = yield* Schema.decodeEffect(ManifestJson)(packedText);
        assert.deepEqual(packedManifest, manifest, `${manifest.name}: pack rewrote the manifest`);

        const targets = yield* Schema.decodeUnknownEffect(
          Schema.Struct({
            exports: Schema.optionalKey(Target),
            bin: Schema.optionalKey(Target),
          }),
        )(manifest);

        for (const target of leaves([targets.exports ?? [], targets.bin ?? []])) {
          assert.ok(
            Str.startsWith("./src/")(target),
            `${manifest.name}: export or bin outside src`,
          );
          assert.ok(
            archive.has(`package/${Str.slice(2)(target)}`),
            `${manifest.name}: missing ${target}`,
          );
        }

        return { manifest, artifact, label };
      }),
    { concurrency: 1 },
  );

  assert.ok(Arr.isArrayNonEmpty(packages), "No packages discovered");

  const selections = [
    ...pipe(
      packages,
      Arr.map((pkg) => ({ label: pkg.label, selection: Arr.of(pkg) })),
    ),
    { label: "combined", selection: packages },
  ];

  for (const { label, selection } of selections) {
    const consumer = `${temporary}/${label}`;
    const plugin = selection.length === 1 && selection[0].manifest["bin"] === undefined;

    const dependencies = pipe(
      selection,
      Arr.flatMap(({ manifest, artifact }) => [
        ...(plugin ? [] : Record.toEntries(manifest.peerDependencies ?? {})),
        Tuple.make(manifest.name, artifact),
      ]),
      Record.fromEntries,
    );

    const consumerManifest = yield* encodeJson({ private: true, type: "module", dependencies });

    const expected = yield* encodeJson({
      packages: pipe(
        selection,
        Arr.map(({ manifest }) => manifest),
      ),
      versions: Record.fromEntries(pins),
    });

    yield* fs.makeDirectory(consumer);
    yield* fs.writeFileString(`${consumer}/package.json`, consumerManifest);
    yield* fs.writeFileString(`${consumer}/expected.json`, expected);
    yield* fs.copyFile(
      `${import.meta.dir}/fixtures/install-consumer.mjs`,
      `${consumer}/verify.mjs`,
    );
    yield* run(`${label}: install`, consumer, [
      plugin ? "npm" : process.execPath,
      "install",
      "--ignore-scripts",
      "--no-audit",
    ]);
    const output = yield* run(`${label}: behavior`, consumer, [process.execPath, "verify.mjs"]);
    yield* Console.log(`PASS ${label}\n${Str.trim(output)}`);
  }

  yield* Console.log("PASS independent and combined packed consumers");
});

await main.pipe(Effect.scoped, Effect.provide(BunFileSystem.layer), Effect.runPromise);
