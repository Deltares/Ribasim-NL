import assert from "node:assert/strict";
import { test } from "node:test";
import { applyVisibility, formatHash, selectionHref, selectionParams, viewOf, visibilityParams } from "./hash.ts";

test("formatHash keeps the view, node references and lists readable", () => {
  const params = new URLSearchParams({ map: "14/51.8393/6.18029", node: "Rijkswaterstaat:bnd:LOBH", hide: "Pump,listen" });
  assert.equal(formatHash(params), "#map=14/51.8393/6.18029&node=Rijkswaterstaat:bnd:LOBH&hide=Pump,listen");
  // Characters that would end a parameter stay encoded
  assert.equal(formatHash(new URLSearchParams({ node: "Limburg:a&b=c" })), "#node=Limburg:a%26b%3Dc");
});

test("visibilityParams lists only the layers that differ from the defaults", () => {
  const defaults = new Map([["Basin", true], ["Pump", true], ["control", false], ["listen", false]]);
  assert.deepEqual(visibilityParams(new Map(defaults), defaults), { show: null, hide: null });
  const visible = new Map([["Basin", true], ["Pump", false], ["control", true], ["listen", false]]);
  assert.deepEqual(visibilityParams(visible, defaults), { show: "control", hide: "Pump" });
});

test("applyVisibility restores the layers of a link, and skips layers the model lacks", () => {
  const visible = new Map([["Basin", true], ["Pump", true], ["control", false]]);
  applyVisibility(visible, "control,PidControl", "Pump");
  assert.deepEqual([...visible], [["Basin", true], ["Pump", false], ["control", true]]);
  applyVisibility(visible, null, null);
  assert.deepEqual([...visible], [["Basin", true], ["Pump", false], ["control", true]]);
});

test("viewOf reads the view of a URL", () => {
  assert.equal(viewOf("https://ribasim.nl/viewer.html?commit=abc#map=7/52.1/5.3&t=2017-01-01"), "7/52.1/5.3");
  assert.equal(viewOf("https://ribasim.nl/viewer.html#node=5"), null);
});

test("a feature is named in the hash by the reference of its node, or else by its id", () => {
  const network = {
    nodeRow: new Map([[8005802, 0], [1300001, 1], [1300002, 2]]),
    nodeRef: ["Rijkswaterstaat:Markermeer", "Rijnland:a", null],
    // The reference of node 1300001 is not its own
    nodeByRef: new Map([["Rijkswaterstaat:Markermeer", 8005802]]),
  };
  assert.deepEqual(selectionParams(network, { kind: "node", id: 8005802 }), { node: "Rijkswaterstaat:Markermeer", link: null });
  assert.deepEqual(selectionParams(network, { kind: "node", id: 1300001 }), { node: "1300001", link: null });
  assert.deepEqual(selectionParams(network, { kind: "link", id: 7 }), { node: null, link: "7" });
  assert.deepEqual(selectionParams(network, null), { node: null, link: null });
  assert.equal(selectionHref(network, { kind: "node", id: 8005802 }), "#node=Rijkswaterstaat:Markermeer");
  assert.equal(selectionHref(network, { kind: "node", id: 1300002 }), "#node=1300002");
  assert.equal(selectionHref(network, { kind: "link", id: 7 }), "#link=7");
});
