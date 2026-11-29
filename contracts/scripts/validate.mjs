// Validates every contract fixture against its JSON Schema.
//
// Layout rule: the schema `<dir>/<name>.schema.json` owns the fixtures
// `examples/<dir>/<name>.valid.json` (must pass) and
// `examples/<dir>/<name>.invalid.json` (must fail).
// Schemas with only `$defs` (no top-level type) are definitions and need no fixtures.
//
// Exits non-zero if a fixture is missing, a valid fixture fails, an invalid
// fixture passes, or a fixture has no matching schema.

import { readFileSync, readdirSync, statSync } from "node:fs";
import { join, relative, dirname, basename } from "node:path";
import { fileURLToPath } from "node:url";
import Ajv2020 from "ajv/dist/2020.js";
import addFormats from "ajv-formats";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const schemaDirs = ["llm", "events", "http"];

function walk(dir) {
  return readdirSync(dir).flatMap((name) => {
    const p = join(dir, name);
    return statSync(p).isDirectory() ? walk(p) : [p];
  });
}

const readJson = (p) => JSON.parse(readFileSync(p, "utf8"));

const ajv = new Ajv2020({ strict: true, strictTypes: false, strictRequired: false, allErrors: true });
addFormats(ajv);

const schemas = schemaDirs
  .flatMap((d) => walk(join(root, d)))
  .filter((p) => p.endsWith(".schema.json"))
  .map((path) => ({ path, rel: relative(root, path), json: readJson(path) }));

for (const s of schemas) ajv.addSchema(s.json);

const failures = [];
const expectedFixtures = new Set();
let checked = 0;

for (const s of schemas) {
  const isDefsOnly = !("type" in s.json) && !("allOf" in s.json) && "$defs" in s.json;
  if (isDefsOnly) continue;

  const validate = ajv.getSchema(s.json.$id);
  const stem = basename(s.rel, ".schema.json");
  const dir = dirname(s.rel);

  for (const kind of ["valid", "invalid"]) {
    const fixtureRel = join("examples", dir, `${stem}.${kind}.json`);
    expectedFixtures.add(fixtureRel);
    let data;
    try {
      data = readJson(join(root, fixtureRel));
    } catch (e) {
      failures.push(`${fixtureRel}: cannot read fixture (${e.message})`);
      continue;
    }
    checked++;
    const ok = validate(data);
    if (kind === "valid" && !ok) {
      failures.push(`${fixtureRel}: expected VALID against ${s.rel}, got errors:\n${ajv.errorsText(validate.errors, { separator: "\n    " })}`);
    } else if (kind === "invalid" && ok) {
      failures.push(`${fixtureRel}: expected INVALID against ${s.rel}, but it passed`);
    } else {
      const note = kind === "invalid" ? ` (rejected: ${validate.errors.length} error(s), first: ${validate.errors[0].instancePath || "/"} ${validate.errors[0].message})` : "";
      console.log(`ok   ${fixtureRel}${note}`);
    }
  }
}

for (const f of walk(join(root, "examples"))) {
  const rel = relative(root, f);
  if (rel.endsWith(".json") && !expectedFixtures.has(rel)) {
    failures.push(`${rel}: fixture has no matching schema`);
  }
}

if (failures.length) {
  console.error(`\n${failures.length} problem(s):\n- ${failures.join("\n- ")}`);
  process.exit(1);
}
console.log(`\nAll ${checked} fixtures behave as expected across ${schemas.length} schemas.`);
