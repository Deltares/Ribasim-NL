/** Create HTML and SVG elements. */

const SVG = "http://www.w3.org/2000/svg";

/** Create an element; children are added as text nodes so data is never parsed as HTML. */
export function el<K extends keyof HTMLElementTagNameMap>(
  tag: K,
  props: Partial<HTMLElementTagNameMap[K]> = {},
  ...children: (Node | string)[]
): HTMLElementTagNameMap[K] {
  const element = Object.assign(document.createElement(tag), props);
  element.append(...children);
  return element;
}

/**
 * A link that acts in place on a plain click. Its `href` gives the same result in a new tab, for a click with a
 * modifier key or the middle button, and to copy.
 */
export function actionLink(text: string, href: string, act: () => void): HTMLAnchorElement {
  const link = el("a", { href }, text);
  link.addEventListener("click", (event) => {
    if (event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return;
    event.preventDefault();
    act();
  });
  return link;
}

/** Create an SVG element with attributes, and optionally text. */
export function svg<K extends keyof SVGElementTagNameMap>(
  tag: K,
  attributes: Record<string, string | number>,
  text?: string,
): SVGElementTagNameMap[K] {
  const element = document.createElementNS(SVG, tag);
  for (const [key, value] of Object.entries(attributes)) element.setAttribute(key, String(value));
  if (text !== undefined) element.textContent = text;
  return element;
}

/** An icon of a path in a 16 by 16 box, drawn in the color of the text. */
export function icon(path: string): SVGSVGElement {
  const root = svg("svg", { viewBox: "0 0 16 16", width: 14, height: 14, "aria-hidden": "true" });
  root.append(svg("path", { d: path, fill: "none", stroke: "currentColor", "stroke-width": 1.5 }));
  return root;
}
