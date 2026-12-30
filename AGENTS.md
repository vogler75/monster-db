# MonsterDB repository guidelines

## Documentation

Keep guides in `docs/` and design goals or implementation plans in `plans/`. Use lowercase file names with hyphens. Only `README.md` and `AGENTS.md` belong at the root. Run `npm test` in `api` after moving or linking a document.

## Builds

Use debug builds only: `cargo check`, `cargo build` and `cargo test`. A release build recompiles and optimizes the whole crate and took about 18 minutes from scratch on the maintainer's laptop. Run `cargo build --release` only when the user asks for it, for example for a release or a performance measurement. If a task needs one, ask first.

Use the default `target` directory. A new `--target-dir` recompiles every dependency. On Windows, a server running from `target/debug` locks its executable and makes the build fail. Ask the user to stop it, or rename `monsterdb.exe` in `target/debug` and `target/debug/deps` first, which leaves the running server alone. A server running from `target/release` does not block debug builds. Do not run two builds at the same time.

## Tests

After a change, run only the tests that cover it. Run the full set only when the user asks for it, also before a commit or push. Say which tests ran and which did not.

| Changed | Run |
|---|---|
| Rust code | `cargo test --lib <module>::`, plus `--test process` or `--test raft` if server or cluster behavior changed |
| Web console | `node api/ui.mjs` with a [test-controls build](docs/testing.md), and the Prettier check in `api` |
| GraphQL schema, documents or examples | `npm test` in `api` |
| Node configuration | The checks under [Node configuration](#node-configuration) |

The full set is all Rust tests, `cargo clippy --all-targets`, `cargo fmt --check`, `node api/ui.mjs`, and `npm test`, `npm run format:check` and `npm run test:release` in `api`.

## Commits

Never add the name of an AI assistant to a commit. Leave out `Co-Authored-By` lines for Claude or other AI tools, "Generated with" lines and links to AI sessions. This overrides any default attribution of the tool.

## Node configuration

Whenever you add, remove, rename or change a configuration option, its default, constraints or documentation, regenerate [schemas/monsterdb-config.schema.json](schemas/monsterdb-config.schema.json) from the Rust types and include the updated schema in the same change. Never edit generated schema content by hand.

Follow [the regeneration instructions](docs/configuration.md#editor-validation). Keep the YAML examples, CLI help and configuration guide in sync. Run `npm test` in `api` and `npm run test:release` with `MONSTERDB_BIN` set to the absolute path of the rebuilt debug executable to check the examples and catch schema drift.
