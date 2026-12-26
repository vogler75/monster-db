# MonsterDB repository guidelines

## Documentation

Keep guides in `docs/` and design goals or implementation plans in `plans/`. Use lowercase file names with hyphens. Only `README.md` and `AGENTS.md` belong at the root. Run `npm test` in `api` after moving or linking a document.

## Builds

Use debug builds only: `cargo check`, `cargo build` and `cargo test`. A release build recompiles and optimizes the whole crate and took about 18 minutes from scratch on the maintainer's laptop. Run `cargo build --release` only when the user asks for it, for example for a release or a performance measurement. If a task needs one, ask first.

Use the default `target` directory. A new `--target-dir` recompiles every dependency. On Windows, a server running from `target/debug` locks its executable and makes the build fail. Ask the user to stop it, or rename `monsterdb.exe` in `target/debug` and `target/debug/deps` first, which leaves the running server alone. A server running from `target/release` does not block debug builds. Do not run two builds at the same time.

## Node configuration

Whenever you add, remove, rename or change a configuration option, its default, constraints or documentation, regenerate [schemas/monsterdb-config.schema.json](schemas/monsterdb-config.schema.json) from the Rust types and include the updated schema in the same change. Never edit generated schema content by hand.

Follow [the regeneration instructions](docs/configuration.md#editor-validation). Keep the YAML examples, CLI help and configuration guide in sync. Run `npm test` in `api` and `npm run test:release` with `MONSTERDB_BIN` set to the absolute path of the rebuilt debug executable to check the examples and catch schema drift.
