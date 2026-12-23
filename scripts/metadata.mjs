import * as Array from "effect/Array";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as Record from "effect/Record";
import * as Schema from "effect/Schema";
import * as Str from "effect/String";

const Dependencies = Schema.Record(Schema.String, Schema.mutableKey(Schema.String)).pipe(
  Schema.optionalKey,
);

const groups = {
  dependencies: Dependencies,
  peerDependencies: Dependencies,
  devDependencies: Dependencies,
  optionalDependencies: Dependencies,
};

const Manifest = Schema.StructWithRest(
  Schema.Struct({
    name: Schema.NonEmptyString,
    version: Schema.String.pipe(Schema.mutableKey),
    ...groups,
  }),
  [Schema.Record(Schema.String, Schema.Json)],
);

export const ManifestJson = Schema.fromJsonString(Manifest);

const encode = Schema.encodeEffect(Schema.fromJsonString(Schema.JsonObject, { space: 2 }));

const MetadataError = Schema.TaggedStruct("Metadata.Error", { message: Schema.String });

/** @param {string} message */
const invalid = (message) => MetadataError.make({ message });

/** @param {unknown} cause */
const ioError = (cause) => invalid(String(cause));

/** @param {string} file */
const read = (file) =>
  Effect.tryPromise({ try: () => Bun.file(file).text(), catch: ioError }).pipe(
    Effect.flatMap(Schema.decodeEffect(ManifestJson)),
  );

export const root = Bun.fileURLToPath(new URL("..", import.meta.url));

const ExactVersion = Schema.String.check(
  Schema.isPattern(/^(?:npm:[\w.-]+@)?\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$/u),
).pipe(Schema.brand("Package.ExactVersion"));

const parseVersion = Schema.decodeEffect(ExactVersion);

export const workspace = Effect.gen(function* workspace() {
  const manifest = yield* read(`${root}package.json`);

  /** @param {string} value */
  const requireVersion = (value, name = manifest.name) =>
    parseVersion(value).pipe(
      Effect.mapError(() => invalid(`${name} needs an exact version, got ${value}`)),
    );

  const rootVersion = yield* requireVersion(manifest.version);

  /** @type {Map<string, typeof ExactVersion.Type>} */
  const versions = new Map();

  for (const [name, version] of Record.toEntries(manifest.devDependencies ?? {})) {
    const exact = yield* requireVersion(version, name);
    versions.set(name, exact);
  }

  const entries = yield* Effect.try({
    try: () =>
      Array.sort(
        new Bun.Glob("*/").scanSync({
          cwd: `${root}packages`,
          onlyFiles: false,
          dot: true,
          followSymlinks: false,
        }),
        Str.Order,
      ),
    catch: ioError,
  });

  const packages = [];

  for (const label of entries) {
    const directory = `${root}packages/${label}`;
    const filename = `${directory}/package.json`;
    const fields = yield* read(filename);

    if (/^(?:@[^/]+\/)?(?<name>[^/]+)$/u.exec(fields.name)?.groups?.["name"] !== label) {
      return yield* Effect.fail(invalid(`${filename}: package name must match its directory`));
    }

    packages.push({ label, directory, filename, manifest: fields });
  }

  return { rootVersion, versions, packages };
});

const main = Effect.gen(function* main() {
  if (Array.some(Array.drop(process.argv, 2), (arg) => arg !== "--write")) {
    return yield* Effect.fail(invalid("Usage: bun scripts/metadata.mjs [--write]"));
  }

  const { rootVersion, versions, packages } = yield* workspace;
  const changes = [];
  const updates = [];

  for (const { filename, manifest: fields } of packages) {
    const { name: packageName, version: packageVersion } = fields;
    const before = changes.length;

    if (packageVersion !== rootVersion) {
      changes.push(`${packageName}: version ${packageVersion} -> ${rootVersion}`);
      fields.version = rootVersion;
    }

    for (const group of Record.keys(groups)) {
      const dependencies = fields[group] ?? {};

      for (const [name, version] of Record.toEntries(dependencies)) {
        const expected = versions.get(name);

        if (expected === undefined) {
          return yield* Effect.fail(invalid(`${packageName}: ${name} has no root version`));
        }

        if (version === expected) {
          continue;
        }

        changes.push(`${packageName}: ${group}.${name} ${version} -> ${expected}`);
        dependencies[name] = expected;
      }
    }

    if (before !== changes.length) {
      updates.push({ filename, pkg: fields });
    }
  }

  if (changes.length === 0) {
    return yield* Console.log("Package versions and dependencies match the root manifest.");
  }

  if (process.argv.includes("--write")) {
    for (const { filename, pkg } of updates) {
      const content = yield* encode(pkg);
      yield* Effect.tryPromise({ try: () => Bun.write(filename, `${content}\n`), catch: ioError });
    }

    return yield* Console.log(Array.join(changes, "\n"));
  }

  process.exitCode = 1;

  return yield* Console.error(
    `${Array.join(changes, "\n")}\nRun bun run sync:metadata to update the package manifests.`,
  );
});

if (import.meta.main) {
  await Effect.runPromise(main);
}
