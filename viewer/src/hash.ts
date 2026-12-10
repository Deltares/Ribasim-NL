/** The state of the viewer in the hash of the URL, next to the `map=zoom/lat/lon` of MapLibre. */

export function hashParams(): URLSearchParams {
  return new URLSearchParams(location.hash.slice(1));
}

/**
 * The hash of parameters. It keeps the view of MapLibre, the reference of a node and the lists of layers readable
 * instead of percent-encoded.
 */
export function formatHash(params: URLSearchParams): string {
  const readable = params.toString().replaceAll("%2F", "/").replaceAll("%3A", ":").replaceAll("%40", "@").replaceAll("%2C", ",");
  return `#${readable}`;
}

/**
 * Change parameters of the hash, or remove them with null. The entry in the history of the browser is replaced, like
 * MapLibre does for the view, unless `push` adds one, so that going back returns to the hash as it was.
 */
export function writeHash(updates: Record<string, string | null>, push = false): void {
  const params = hashParams();
  for (const [key, value] of Object.entries(updates)) {
    if (value === null) params.delete(key);
    else params.set(key, value);
  }
  const hash = formatHash(params);
  if (push) history.pushState(history.state, "", hash);
  else history.replaceState(history.state, "", hash);
}

/** The `show` and `hide` parameters of the hash: the layers that are shown or hidden other than by default. */
export function visibilityParams(
  visible: ReadonlyMap<string, boolean>,
  defaults: ReadonlyMap<string, boolean>,
): { show: string | null; hide: string | null } {
  const changed = (shown: boolean) => [...visible].filter(([key, value]) => value === shown && defaults.get(key) === !shown).map(([key]) => key);
  const list = (keys: string[]) => (keys.length ? keys.join(",") : null);
  return { show: list(changed(true)), hide: list(changed(false)) };
}

/** Show and hide the layers of the `show` and `hide` parameters of the hash; layers the model lacks are skipped. */
export function applyVisibility(visible: Map<string, boolean>, show: string | null, hide: string | null): void {
  for (const [keys, shown] of [[show, true], [hide, false]] as const) {
    for (const key of keys?.split(",") ?? []) {
      if (visible.has(key)) visible.set(key, shown);
    }
  }
}

/** The `map` parameter of the hash of a URL: the view of MapLibre, or null without one. */
export function viewOf(url: string): string | null {
  return new URLSearchParams(new URL(url).hash.slice(1)).get("map");
}

/** A selected node or link. */
export type Selection = { kind: "node" | "link"; id: number };

/** The references of the nodes of a network, see `Network`. */
export interface FeatureRefs {
  nodeRow: Map<number, number>;
  nodeRef: (string | null)[];
  nodeByRef: Map<string, number>;
}

/**
 * The parameters of the hash that name a feature, or clear it for null: a node by its reference, which stays the same
 * when the node is renumbered, if it has one of its own, and else by its id, like a link.
 */
export function selectionParams(
  network: FeatureRefs,
  selection: Selection | null,
): { node: string | null; link: string | null } {
  let node: string | null = null;
  if (selection?.kind === "node") {
    const ref = network.nodeRef[network.nodeRow.get(selection.id) ?? -1] ?? null;
    node = ref !== null && network.nodeByRef.get(ref) === selection.id ? ref : String(selection.id);
  }
  return { node, link: selection?.kind === "link" ? String(selection.id) : null };
}

/** The link to a feature of this model: a hash without a view, so that a new tab zooms to the feature. */
export function selectionHref(network: FeatureRefs, selection: Selection): string {
  const { node, link } = selectionParams(network, selection);
  return formatHash(new URLSearchParams(node === null ? { link: link! } : { node }));
}
