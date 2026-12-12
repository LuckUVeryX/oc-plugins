Use dedicated task worktrees under the primary checkout's `.worktrees/`.

This repo is greenfield. Make breaking changes directly without migrations, deprecations or compatibility shims.

Write idiomatic Effect and TypeScript. Keep pure logic in plain functions. Use Effect for I/O, typed failures and resource lifetimes. Decode external data at the boundary and let TypeScript infer types from schemas.

Run `bun run typecheck` first. Fix every `effect-tsgo` diagnostic, including suggestions, in the code rather than weakening the rules.

Write a test only when a regression would break a user or agent and go unnoticed: a contract other code or agents depend on, a security or privacy boundary, or a bug that already happened. Leave schema validation, config parsing and library behaviour to the libraries that own them. When a test stops meeting this bar, delete it.
