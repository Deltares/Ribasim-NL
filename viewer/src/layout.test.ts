import assert from "node:assert/strict";
import { test } from "node:test";
import { fitPadding, panelCover } from "./layout.ts";

const box = (left: number, top: number, width: number, height: number) => ({ left, top, width, height, right: left + width, bottom: top + height });

test("panelCover is the right side of the map on a wide screen", () => {
  const map = box(0, 62, 1600, 860);
  assert.deepEqual(panelCover(box(1170, 72, 420, 820), map), { right: 430, bottom: 0 });
  assert.deepEqual(panelCover(null, map), { right: 0, bottom: 0 });
});

test("panelCover is the bottom of the map on a phone, also on a tall one", () => {
  // The sheet takes 55% of the height: on a tall phone that is more than the map is wide
  const tall = box(0, 62, 384, 712);
  assert.deepEqual(panelCover(box(10, 372, 364, 392), tall), { right: 0, bottom: 356 });
  const short = box(0, 62, 390, 540);
  assert.deepEqual(panelCover(box(10, 295, 370, 297), short), { right: 0, bottom: 270 });
});

test("fitPadding keeps the controls, the panel and the time bar clear on a wide screen", () => {
  const map = box(0, 62, 1600, 888);
  const boxes = { panel: box(1170, 72, 420, 848), controls: box(10, 72, 240, 838), timebar: box(220, 810, 720, 110) };
  assert.deepEqual(fitPadding(map, boxes, 80), { top: 80, right: 510, bottom: 220, left: 330 });
  assert.deepEqual(fitPadding(map, { panel: null, controls: null, timebar: null }, 80), { top: 80, right: 80, bottom: 80, left: 80 });
});

test("fitPadding skips the controls on a phone, where they would leave the map no room", () => {
  const map = box(0, 62, 390, 712);
  const boxes = { panel: null, controls: box(10, 72, 240, 660), timebar: box(10, 640, 370, 104) };
  assert.deepEqual(fitPadding(map, boxes, 20), { top: 20, right: 20, bottom: 154, left: 20 });
  // With the sheet open the time bar is above it, which is too much to keep clear
  const sheet = { ...boxes, panel: box(10, 372, 370, 392), timebar: box(10, 322, 370, 40) };
  assert.deepEqual(fitPadding(map, sheet, 20), { top: 20, right: 20, bottom: 376, left: 20 });
});
