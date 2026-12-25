# MonsterDB repository guidelines

## Documentation

Keep guides in `docs/` and design goals or implementation plans in `plans/`. Use lowercase file names with hyphens. Only `README.md` and `AGENTS.md` belong at the root. Run `npm test` in `api` after moving or linking a document.

## Node configuration

Whenever you add, remove, rename or change a configuration option, its default, constraints or documentation, regenerate [schemas/monsterdb-config.schema.json](schemas/monsterdb-config.schema.json) from the Rust types and include the updated schema in the same change. Never edit generated schema content by hand.

Follow [the regeneration instructions](docs/configuration.md#editor-validation). Keep the YAML examples, CLI help and configuration guide in sync. Run `npm test` in `api` and `npm run test:release` against the rebuilt release executable to check the examples and catch schema drift.
