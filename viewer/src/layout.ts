/** Where the panels of the viewer leave room on the map. */

/** A box on the page, like a `DOMRect`. */
interface Box {
  left: number;
  top: number;
  right: number;
  bottom: number;
  width: number;
  height: number;
}

/**
 * The part of the map that the panel covers, in pixels: its right side, or its bottom on phones, where the panel is a
 * sheet as wide as the map. At most half the map, so features zoomed to beside the panel stay on the map.
 */
export function panelCover(panel: Box | null, map: Box): { right: number; bottom: number } {
  if (!panel) return { right: 0, bottom: 0 };
  const right = Math.max(0, map.right - panel.left);
  const bottom = Math.max(0, map.bottom - panel.top);
  // A sheet at the bottom spans the map; it can be higher than the map is wide, so its sizes do not tell the side
  const sheet = panel.width > map.width / 2;
  return sheet ? { right: 0, bottom: Math.min(bottom, map.height / 2) } : { right: Math.min(right, map.width / 2), bottom: 0 };
}

/** The least room to keep for the map between the paddings, as a part of its size */
const MIN_MAP_PART = 0.4;

/**
 * Room around bounds to zoom to, so they end up beside the boxes over the map: the column of controls on the left, the
 * panel, and the time bar at the bottom. A box is skipped if the map would keep too little room, as on phones.
 */
export function fitPadding(
  map: Box,
  boxes: { panel: Box | null; controls: Box | null; timebar: Box | null },
  margin: number,
): { top: number; right: number; bottom: number; left: number } {
  const cover = panelCover(boxes.panel, map);
  const fits = (covered: number, size: number) => size - covered - 2 * margin >= MIN_MAP_PART * size;
  let left = boxes.controls ? Math.max(0, boxes.controls.right - map.left) : 0;
  if (!fits(left + cover.right, map.width)) left = 0;
  let bottom = Math.max(cover.bottom, boxes.timebar ? Math.max(0, map.bottom - boxes.timebar.top) : 0);
  if (!fits(bottom, map.height)) bottom = cover.bottom;
  return { top: margin, right: cover.right + margin, bottom: bottom + margin, left: left + margin };
}
