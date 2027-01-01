import assert from "node:assert/strict";
import test from "node:test";

import { inspectGuestSmokeSteps } from "./check-ci-guest-smoke.mjs";

test("flags missing C and C++ guest ABI smoke steps", () => {
  const source = `
build-wasm:
  steps:
    - name: Build and test Zig guest
      run: |
        examples/guest_zig/build.sh
        node examples/guest_zig/test.mjs
`;

  const { missing } = inspectGuestSmokeSteps(source);
  assert.deepEqual(
    missing.map(({ id }) => id),
    ["guest_c", "guest_cpp"],
  );
});

test("accepts workflows that build and test C and C++ guests", () => {
  const source = `
    - name: Build and test C guest
      run: |
        examples/guest_c/build.sh
        node examples/guest_c/test.mjs
    - name: Build and test C++ guest
      run: |
        examples/guest_cpp/build.sh
        node examples/guest_cpp/test.mjs
`;

  assert.deepEqual(inspectGuestSmokeSteps(source).missing, []);
});