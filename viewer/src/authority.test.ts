import assert from "node:assert/strict";
import { test } from "node:test";
import { authorityBounds } from "./authority.ts";

test("authorityBounds is the extent of the nodes of one authority", () => {
  const network = {
    nodeId: Int32Array.from([1300001, 1300002, 8000001]),
    nodeX: Float32Array.from([4.5, 4.75, 6]),
    nodeY: Float32Array.from([52.25, 52, 51]),
  };
  assert.deepEqual(authorityBounds(network, 13), [4.5, 52, 4.75, 52.25]);
  assert.deepEqual(authorityBounds(network, 80), [6, 51, 6, 51]);
  assert.equal(authorityBounds(network, 2), null);
});
