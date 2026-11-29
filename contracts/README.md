# contracts

The single source of truth for data that crosses a service boundary. Java (`api/`), Go (`worker/`) and later `web/` validate against these files instead of keeping their own copies.

| Path | What it describes |
|---|---|
| `llm/course-outline.schema.json` | What the model must return for an outline request |
| `llm/lesson-content.schema.json` | What the model must return for a lesson request |
| `events/envelope.schema.json` | Fields every Kafka event carries |
| `events/common.schema.json` | Shared `$defs` (uuid, provider, usage, error, range); definitions only |
| `events/<topic>.schema.json` | One schema per Kafka topic: `course.requested`, `course.outlined`, `lesson.requested`, `lesson.completed` |
| `http/generate-{request,response,error}.schema.json` | The worker's dev-only `POST /v1/generate` (whole-course provider smoke test; the API's sync mode calls it until Milestone 2 part B) |
| `examples/<dir>/<name>.{valid,invalid}.json` | One fixture that must pass and one that must fail, for each schema |

All schemas use JSON Schema draft 2020-12. Their `$id`s are the files' GitHub URLs on `main` (`https://github.com/Sourav108/text-to-learn/blob/main/contracts/...`). Open one in a browser to read the schema. Validators never fetch them: every schema is loaded from disk, and the `$id`s only resolve `$ref`s between files.

The LLM schemas are self-contained (no `$ref`), so they can be adapted into each provider's structured-output schema format.

## Check the fixtures

```sh
cd contracts
npm ci
npm run validate
```

The check fails if a fixture is missing, a valid fixture fails, an invalid fixture passes, or a fixture has no matching schema. CI runs it on every push.

## Changing a contract

Events carry `schemaVersion`. A change that breaks existing consumers needs a new version, and consumers must handle both versions during rollout.
