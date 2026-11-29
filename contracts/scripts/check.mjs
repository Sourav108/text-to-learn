// Validates JSON files against one contract schema (all contracts are loaded so $refs resolve).
//
//   node contracts/scripts/check.mjs llm/lesson-content.schema.json file1.json [file2.json ...]
//
// Exits non-zero if any file fails, printing its errors.

import { readFileSync, readdirSync, statSync } from "node:fs";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import Ajv2020 from "ajv/dist/2020.js";
import addFormats from "ajv-formats";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const [schemaRel, ...files] = process.argv.slice(2);
if (!schemaRel || files.length === 0) {
  console.error("usage: check.mjs <schema path under contracts/> <file.json>...");
  process.exit(2);
}

const walk = (dir) =>
  readdirSync(dir).flatMap((name) => {
    const p = join(dir, name);
    return statSync(p).isDirectory() ? walk(p) : [p];
  });
const readJson = (p) => JSON.parse(readFileSync(p, "utf8"));

const ajv = new Ajv2020({ strict: true, strictTypes: false, strictRequired: false, allErrors: true });
addFormats(ajv);
for (const p of ["llm", "events", "http"].flatMap((d) => walk(join(root, d)))) {
  if (p.endsWith(".schema.json")) ajv.addSchema(readJson(p));
}
const validate = ajv.getSchema(readJson(join(root, schemaRel)).$id);

let failed = 0;
for (const f of files) {
  if (validate(readJson(f))) {
    console.log(`ok   ${f}`);
  } else {
    failed++;
    console.log(`FAIL ${f}\n    ${ajv.errorsText(validate.errors, { separator: "\n    " })}`);
  }
}
process.exit(failed ? 1 : 0);
