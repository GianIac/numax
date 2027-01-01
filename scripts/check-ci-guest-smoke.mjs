#!/usr/bin/env node

import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const DEFAULT_WORKFLOW = path.join(
  __dirname,
  "..",
  ".github",
  "workflows",
  "ci.yml",
);

const REQUIRED_GUEST_STEPS = [
  {
    id: "guest_c",
    build: "examples/guest_c/build.sh",
    test: "examples/guest_c/test.mjs",
  },
  {
    id: "guest_cpp",
    build: "examples/guest_cpp/build.sh",
    test: "examples/guest_cpp/test.mjs",
  },
];

/**
 * @param {string} source workflow file contents
 * @returns {{ missing: Array<{ id: string, detail: string }> }}
 */
export function inspectGuestSmokeSteps(source) {
  const missing = [];
  for (const guest of REQUIRED_GUEST_STEPS) {
    if (!source.includes(guest.build) || !source.includes(guest.test)) {
      missing.push({
        id: guest.id,
        detail: `expected ${guest.build} and ${guest.test} in build-wasm job`,
      });
    }
  }
  return { missing };
}

function main() {
  const workflowPath = process.argv[2] ?? DEFAULT_WORKFLOW;
  const source = fs.readFileSync(workflowPath, "utf8");
  const { missing } = inspectGuestSmokeSteps(source);
  if (missing.length > 0) {
    for (const entry of missing) {
      console.error(`${entry.id}: ${entry.detail}`);
    }
    process.exit(1);
  }
}

if (process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1]) {
  main();
}