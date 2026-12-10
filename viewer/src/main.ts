import "maplibre-gl/dist/maplibre-gl.css";
import "uplot/dist/uPlot.min.css";
import "@fontsource/atkinson-hyperlegible-next/latin-400.css";
import "@fontsource/atkinson-hyperlegible-next/latin-600.css";
import "./style.css";

import type { PickingInfo } from "@deck.gl/core";
import { DataFilterExtension, PathStyleExtension } from "@deck.gl/extensions";
import { IconLayer, PathLayer, ScatterplotLayer, TextLayer } from "@deck.gl/layers";
import { MapboxOverlay } from "@deck.gl/mapbox";
import * as maplibregl from "maplibre-gl";
// maplibre resolves its worker at runtime, which bundlers cannot follow
import maplibreWorkerUrl from "maplibre-gl/dist/maplibre-gl-worker.mjs?worker&url";
import { Protocol } from "pmtiles";
import { authorityBounds, authorityName, authorityRows, networkAuthorities } from "./authority.ts";
import { BASEMAPS, basemapStyle, DEFAULT_BASEMAP, withOverlays } from "./basemaps.ts";
import { ColorScale, formatLabel, formatNumber, normalize, rgb, type RGBA } from "./colors.ts";
import {
  fileUrl,
  loadSource,
  type Comparison,
  type Manifest,
  type ModelDiff,
  type Notice,
  type ResultKind,
  type RunInfo,
} from "./data.ts";
import {
  CONTEXT_COLOR,
  DIFF_CSS,
  DiffFilter,
  describeDiff,
  describeResult,
  diffSummary,
  ResultColors,
  statusColors,
} from "./diff.ts";
import { actionLink, el, icon } from "./dom.ts";
import {
  applyVisibility,
  hashParams,
  selectionHref,
  selectionParams,
  viewOf,
  visibilityParams,
  writeHash,
  type Selection,
} from "./hash.ts";
import { fitPadding, panelCover } from "./layout.ts";
import { isId } from "./matching.ts";
import {
  ALWAYS_SHOWN_TYPES,
  idLabel,
  loadNetwork,
  loadSearchIndex,
  type Group,
  type LayerData,
  type Network,
} from "./network.ts";
import { ObservationList, Observations, type ListedObservation, type ObservationChoice } from "./observations.ts";
import { Panel } from "./panel.ts";
import { ResultFrames } from "./results.ts";
import {
  findPlaces,
  parseId,
  PLACE_TYPES,
  placeBounds,
  SearchBox,
  takesText,
  type FeatureKind,
  type Place,
  type SearchOption,
  type SearchResults,
  type TextIndex,
} from "./search.ts";
import {
  ARROW_ICON,
  ARROW_SIZE_PX,
  DEFAULT_LINK_STYLE,
  DEFAULT_NODE_COLOR,
  LINK_STYLES,
  LINK_WIDTH_PX,
  loadIconAtlas,
  NODE_ICON_SIZE_PX,
  NODE_STYLES,
  nodeIconPng,
  type Color,
  type IconAtlas,
} from "./styles.ts";
import { TimeBar, type FlowStyle, type Kind } from "./timebar.ts";

const HIDDEN_BY_DEFAULT = new Set(["ContinuousControl", "DiscreteControl", "PidControl", "control", "listen"]);
// The hovered and selected feature keep their colors, which tell node types, flows and differences apart, and get
// a red outline that stands out from the base map, the black edges of the Basin areas and the status colors
const OUTLINE: Color = [235, 0, 40];
const OUTLINE_CSS = rgb(OUTLINE);
// A white edge keeps the outline visible on red flows or levels and on a dark base map
const OUTLINE_CASING: Color = [255, 255, 255];
const OUTLINE_PX = 2.5;
const OUTLINE_CASING_PX = 1.5;
const HOVER_OPACITY = 0.5;
// Slate ink for the edge of the Observation nodes colored by their fit
const INK: RGBA = [30, 42, 50, 255];
// A quiet base map when comparing models, so the status colors stand out
const COMPARISON_BASEMAP = "grey";
const NO_DATA: RGBA = [170, 170, 170, 255];
const DASHED = [new PathStyleExtension({ dash: true })];
// Hides the differences that are filtered out in the Differences box
const FILTER = new DataFilterExtension({ filterSize: 1 });
const DASH_ARRAY: [number, number] = [4, 2];
// Icons shrink with the map below this size in meters, so dense areas stay readable when zoomed out
const NODE_ICON_SIZE_M = 320;
const ARROW_SIZE_M = 60;
// Link widths in pixels for the smallest and largest flow in the width style; the color scale is
// logarithmic over orders of magnitude, so a cubic ramp keeps all but the larger flows thin
const FLOW_WIDTH_PX: [number, number] = [1, 8];
const FLOW_WIDTH_POWER = 3;
const NO_FLOW_WIDTH_PX = 0.5;
// Details that are too small to see when zoomed out, and slow to draw
const ARROW_MIN_ZOOM = 10;
const BASIN_OUTLINE_MIN_ZOOM = 9;
const LABEL_MIN_ZOOM = 13;
// Zoomed out, tens of thousands of overlapping icons are unreadable, so nodes are small dots in their icon color
const NODE_ICON_MIN_ZOOM = 10;
// The dots grow from the minimum to the maximum size towards that zoom level
const NODE_DOT_RADIUS_M = 250;
const NODE_DOT_PX: [number, number] = [1, 3];
const MAX_LABELS = 2000;
// The flow labels in pixels, to leave out those that would overlap, see `Viewer.updateLabels`
const LABEL_SIZE_PX = 11;
const LABEL_CHAR_PX = 6.5;
const LABEL_PADDING_PX: [number, number] = [2, 1];
const LABEL_OFFSET_PX: [number, number] = [0, -12];
// The Basin / areas as features of the map, for their feature states
const BASIN_AREAS = { source: "basin_area", sourceLayer: "basin_area" };
// Sources and layers kept when the base map style changes
const OVERLAY_SOURCES = new Set(["basin_area", "basin_area_base", "waterboards"]);
// The status ring around a differing node, relative to the icon size; when zoomed out the rings of dense
// differences would merge into blobs, so they are small dots on top of the icons instead
const DIFF_RING_SCALE = 0.75;
const DIFF_RING_MIN_ZOOM = 10;
const DIFF_DOT_PX = 3;
// The ring around the hovered and selected node, relative to the icon size
const OUTLINE_RING_SCALE = 0.9;
const CONTEXT_LINK_WIDTH_PX = 1;
// The radius of the Observation nodes colored by their fit, zoomed out and in; those without a value are half as large
const FIT_RADIUS_PX: [number, number] = [4, 7];
// Room around the features and places that are zoomed to
const FIT_PADDING_PX = 80;
// How far to zoom in on a node at most
const NODE_ZOOM = 14;
// The most nodes and links the search lists
const MAX_SEARCH_FEATURES = 6;
// How far to zoom in on a small place at most, and on the center of a place whose outline is not found
const PLACE_MAX_ZOOM = 13;
const PLACE_ZOOM = 12;
// A map pin, the symbol of the places in the search
const PIN_ICON = "M8 14.5s4.5-4.2 4.5-8a4.5 4.5 0 0 0-9 0c0 3.8 4.5 8 4.5 8zM8 8a1.5 1.5 0 1 0 0-3 1.5 1.5 0 0 0 0 3z";

/**
 * The selected feature in the hash: a node by its water authority and key, which stay the same when it is renumbered,
 * like `node=Rijkswaterstaat:Markermeer`, or a node or link by its id.
 */
function selectionFromHash(network: Network): Selection | null {
  const params = hashParams();
  for (const kind of ["node", "link"] as const) {
    const value = params.get(kind);
    if (value === null) continue;
    const id = kind === "node" && !isId(value) ? network.nodeByRef.get(value) : Number(value);
    if (id !== undefined && Number.isInteger(id)) return { kind, id };
  }
  return null;
}

/** A filter of the Basin / areas of some Basins; `match` looks the ids up, where `in` would search the list. */
function areaFilter(ids: number[]): maplibregl.ExpressionSpecification {
  // `match` needs at least one label, and unique ones
  const unique = [...new Set(ids)];
  return unique.length ? ["match", ["get", "node_id"], unique, true, false] : ["boolean", false];
}

/** The `waterbeheercode` of the authority to show in the hash, or null to show all, see `Viewer.setAuthority`. */
function authorityFromHash(): number | null {
  const value = hashParams().get("authority");
  const code = Number(value);
  return value !== null && Number.isInteger(code) && code > 0 ? code : null;
}

/** The base map without a choice of the user: a quiet one when comparing models. */
const defaultBasemap = (comparing: boolean) => (comparing ? COMPARISON_BASEMAP : DEFAULT_BASEMAP);

/** The base map in the hash, or else the default. */
function initialBasemap(comparing: boolean): string {
  const id = hashParams().get("base");
  return id !== null && id in BASEMAPS ? id : defaultBasemap(comparing);
}

const sameSelection = (a: Selection | null, b: Selection | null) => a?.kind === b?.kind && a?.id === b?.id;

/** The node or link type of the features of the result frames of each kind. */
const FRAME_TYPES: Record<Kind, string> = { flow: "flow", basin: "Basin", observation: "Observation" };

/** Per-feature colors, widths and values of the current time step, indexed like the features of a layer group. */
interface Coloring {
  colors: Uint8Array;
  /** Line widths in pixels for the width style */
  widths: Float32Array;
  values: Float32Array;
  version: number;
}

/** The coloring of a group by values whose index in the group is `local`, or their own index if null. */
function coloring(
  scale: ColorScale,
  values: Float32Array,
  local: Int32Array | null,
  length: number,
  version: number,
): Coloring {
  const colors = new Uint8Array(length * 4);
  for (let i = 0; i < length; i++) colors.set(NO_DATA, i * 4);
  const widths = new Float32Array(length).fill(NO_FLOW_WIDTH_PX);
  const localValues = new Float32Array(length).fill(Number.NaN);
  const [minWidth, maxWidth] = FLOW_WIDTH_PX;
  values.forEach((value, i) => {
    const index = local ? local[i] : i;
    if (index < 0) return;
    localValues[index] = value;
    if (!scale.write(value, colors, index * 4)) colors.set(NO_DATA, index * 4);
    const t = normalize(scale.variable, value);
    if (!Number.isNaN(t)) widths[index] = minWidth + t ** FLOW_WIDTH_POWER * (maxWidth - minWidth);
  });
  return { colors, widths, values: localValues, version };
}

/** A deck.gl accessor of the color of each feature, from four RGBA bytes per feature. */
function colorAt(colors: Uint8Array): (object: unknown, info: { index: number }) => Uint8Array {
  return (_, { index }) => colors.subarray(index * 4, index * 4 + 4);
}

/** The index of each feature of the result frames in its node or link group, or -1. */
interface ResultIndex {
  flow: Int32Array;
  basin: Int32Array;
  /** The ids of the Basins in the frames, to color their areas */
  basinIds: Int32Array;
  observation: Int32Array;
}

/** Layer props of the filter of the Differences box. */
interface FilterProps {
  extensions: DataFilterExtension[];
  getFilterValue?: (object: unknown, info: { index: number }) => number;
  filterRange?: [number, number];
  updateTriggers: { getFilterValue?: number };
}

interface Label {
  position: [number, number];
  text: string;
}

/** Screen boxes of placed labels, in a grid of cells, to find overlaps without comparing all pairs. */
class LabelGrid {
  private static readonly CELL_PX = 64;
  private readonly cells = new Map<string, [number, number, number, number][]>();

  /** Place a box if it overlaps no placed box; returns whether it was placed. */
  place(box: [number, number, number, number]): boolean {
    const keys = this.keys(box);
    const overlaps = (other: [number, number, number, number]) =>
      box[0] < other[2] && other[0] < box[2] && box[1] < other[3] && other[1] < box[3];
    if (keys.some((key) => this.cells.get(key)?.some(overlaps))) return false;
    for (const key of keys) {
      const cell = this.cells.get(key);
      if (cell) cell.push(box);
      else this.cells.set(key, [box]);
    }
    return true;
  }

  private keys([left, top, right, bottom]: [number, number, number, number]): string[] {
    const size = LabelGrid.CELL_PX;
    const keys: string[] = [];
    for (let x = Math.floor(left / size); x <= Math.floor(right / size); x++) {
      for (let y = Math.floor(top / size); y <= Math.floor(bottom / size); y++) keys.push(`${x},${y}`);
    }
    return keys;
  }
}

/** A layer in the layer list. */
interface LayerRow {
  key: string;
  label: string;
  symbol?: HTMLElement;
  /** The number of features that are shown for the chosen authority */
  count?: () => number;
}

class Viewer {
  private readonly visible = new Map<string, boolean>();
  /** Which layers are shown without a choice of the user, to keep only the other layers in the URL */
  private readonly defaultVisible: ReadonlyMap<string, boolean>;
  /** The counts in the layer list, which follow the chosen authority */
  private readonly layerCounts: { element: HTMLElement; count: () => number }[] = [];
  private basemap: string;
  private basinAreaColors: { scale: ColorScale; values: Float32Array } | null = null;
  private selection: Selection | null = null;
  private hovered: Selection | null = null;
  private readonly overlay: MapboxOverlay;
  private readonly panel: Panel;
  private frames: ResultFrames | null = null;
  private timeBar: TimeBar | null = null;
  private resultIndex: ResultIndex | null = null;
  private flowColoring: Coloring | null = null;
  private basinColoring: Coloring | null = null;
  /** How well the results fit the measurements of the Observation nodes, if the model has them */
  private observations: Observations | null = null;
  private observationColoring: Coloring | null = null;
  private readonly observationList: ObservationList;
  /** What the list of Observation nodes shows, to update it only when that changes */
  private observationListKey = "";
  private basinAreasColored = false;
  private frameToken = 0;
  private labels: Label[] = [];
  /** Which zoom-dependent details are shown, to redraw only when that changes */
  private detail = "";
  /** Status colors per node or link group, only when comparing models */
  private readonly diffColors = new Map<Group, Uint8Array>();
  /** Status rings around the differing nodes, only when comparing models */
  private readonly diffRings: LayerData | null = null;
  /** The colors of the result differences, only when comparing models that both have results */
  private readonly resultColors: Record<ResultKind, ResultColors> | null = null;
  private readonly filter = new DiffFilter();
  /** Per node or link group, 1 for the features shown by the filter of the Differences box and 0 for the others */
  private readonly diffValues = new Map<Group, Float32Array>();
  private diffRingValues = new Float32Array(0);
  /** The `waterbeheercode` of the authority whose nodes and links are shown, or null for all, see `authorityRows` */
  private authority: number | null = authorityFromHash();
  /** The `authorityRows` of `authority`, computed once per choice */
  private authorityRowsCache: { code: number; rows: ReturnType<typeof authorityRows> } | null = null;
  /** Per node or link group, 1 for the features shown by both filters, or absent if all are shown */
  private readonly filterValues = new Map<Group, Float32Array>();
  private ringFilterValues: Float32Array | undefined;
  private contextFilterValues: { nodes: Float32Array; links: Float32Array } | undefined;
  /** Increased on every change of the filter values, to update the map */
  private filterVersion = 0;
  /** The names and codes of the nodes and links, read once the search is first used, or null if that failed */
  private searchIndex: Promise<TextIndex | null> | null = null;
  /** The names of the nodes and links for the tooltips, once the search index is read */
  private names: TextIndex | null = null;

  constructor(
    private readonly map: maplibregl.Map,
    private readonly root: HTMLElement,
    private readonly manifest: Manifest,
    private readonly network: Network,
    private readonly icons: IconAtlas,
    private readonly comparison: Comparison | null,
  ) {
    this.basemap = initialBasemap(comparison !== null);
    for (const group of [...network.nodeGroups, ...network.linkGroups]) {
      // When comparing, all differences are shown, also of the control nodes and links
      this.visible.set(group.type, comparison !== null || !HIDDEN_BY_DEFAULT.has(group.type));
    }
    this.visible.set("basin_area", true);
    this.visible.set("waterboards", true);
    this.visible.set("unchanged", false);
    this.defaultVisible = new Map(this.visible);
    const params = hashParams();
    applyVisibility(this.visible, params.get("show"), params.get("hide"));
    if (comparison) {
      const { diff } = comparison;
      const results = diff.results && { basin: new ResultColors(diff.results.basin), flow: new ResultColors(diff.results.flow) };
      this.resultColors = results;
      for (const group of network.nodeGroups) {
        const basin = group.type === "Basin" ? results?.basin : undefined;
        this.diffColors.set(group, statusColors(group, network.nodeId, diff.nodes, basin));
      }
      for (const group of network.linkGroups) {
        const flow = group.type === "flow" ? results?.flow : undefined;
        this.diffColors.set(group, statusColors(group, network.linkId, diff.links, flow));
      }
      this.diffRings = this.ringData();
      this.updateDiffValues();
    }
    this.updateFilterValues();

    // Interleaved mode reads `map.transform`, which maplibre-gl 6 no longer exposes
    this.overlay = new MapboxOverlay({
      interleaved: false,
      getTooltip: (info) => this.tooltip(info),
      onHover: (info) => this.hover(info),
      // The canvas of deck.gl is given a tab stop for keys, which the map below it handles
      onLoad: () => {
        const canvas = this.overlay.getCanvas();
        if (!canvas) return;
        canvas.tabIndex = -1;
        canvas.ariaHidden = "true";
      },
    });
    map.addControl(this.overlay);
    this.addMapLayers();
    // Search and layer list share a column; the options of the search cover the boxes below it. Not named "sidebar",
    // which the docs site styles, and moves below its header
    const controls = el("div", { className: "controls" });
    controls.append(this.searchControl());
    const featureLink = (selection: Selection, text: string) => this.featureLink(selection, text);
    if (comparison) {
      controls.append(
        diffSummary(
          comparison.diff,
          this.resultColors,
          network,
          this.filter,
          () => {
            this.updateDiffValues();
            this.updateFilterValues();
            this.colorDiffAreas();
            this.render();
          },
          featureLink,
        ),
      );
    }
    this.observationList = new ObservationList(featureLink);
    controls.append(this.observationList.element, this.layerControl());
    // The controls come before the panel, so the Tab key reaches the search first
    root.append(controls);
    this.panel = new Panel(root, manifest, network, comparison, {
      select: (selection) => this.select(selection, true),
      zoomTo: (selection) => this.zoomTo(selection),
      close: () => this.select(null),
      chooseSubstance: (substance) => {
        this.panel.setSubstance(substance);
        this.timeBar?.setSubstance(substance);
      },
      chooseStep: (step) => void this.timeBar?.setStep(step),
    });
    document.addEventListener("keydown", (event) => this.onKey(event));
    map.on("click", (event: maplibregl.MapMouseEvent) => this.onClick(event));
    map.on("zoom", () => {
      if (this.detail !== this.zoomDetail()) this.render();
    });
    map.on("moveend", () => {
      this.updateLabels();
      this.render();
    });
    this.render();
  }

  /** Positions and colors of the status rings, of all node groups together. */
  private ringData(): LayerData {
    const groups = this.network.nodeGroups;
    const length = groups.reduce((sum, group) => sum + group.rows.length, 0);
    const positions = new Float32Array(length * 2);
    const colors = new Uint8Array(length * 4);
    let offset = 0;
    for (const group of groups) {
      positions.set(group.data.attributes.getPosition.value, offset * 2);
      colors.set(this.diffColors.get(group)!, offset * 4);
      offset += group.rows.length;
    }
    return {
      length,
      attributes: {
        getPosition: { value: positions, size: 2 },
        getLineColor: { value: colors, size: 4, normalized: true },
        getFillColor: { value: colors, size: 4, normalized: true },
      },
    };
  }

  /** Which features the filter of the Differences box shows, per group and for the status rings. */
  private updateDiffValues(): void {
    const { comparison, network, filter, resultColors } = this;
    if (!comparison) return;
    const { diff } = comparison;
    const shown = (id: number, diffs: typeof diff.nodes, results?: ResultColors) =>
      filter.shows(diffs.get(id), results?.diff.differences.has(id) ?? false);
    // The filter does not hide the types that are always shown, see `ALWAYS_SHOWN_TYPES`, only their status rings
    const values = (group: Group, ids: Int32Array, diffs: typeof diff.nodes, results?: ResultColors) =>
      ALWAYS_SHOWN_TYPES.has(group.type)
        ? new Float32Array(group.rows.length).fill(1)
        : Float32Array.from(group.rows, (row) => (shown(ids[row], diffs, results) ? 1 : 0));
    const rings: Float32Array[] = [];
    for (const group of network.nodeGroups) {
      const basin = group.type === "Basin" ? resultColors?.basin : undefined;
      this.diffValues.set(group, values(group, network.nodeId, diff.nodes, basin));
      rings.push(Float32Array.from(group.rows, (row) => (shown(network.nodeId[row], diff.nodes, basin) ? 1 : 0)));
    }
    for (const group of network.linkGroups) {
      const flow = group.type === "flow" ? resultColors?.flow : undefined;
      this.diffValues.set(group, values(group, network.linkId, diff.links, flow));
    }
    this.diffRingValues = new Float32Array(rings.reduce((sum, part) => sum + part.length, 0));
    let offset = 0;
    for (const part of rings) {
      this.diffRingValues.set(part, offset);
      offset += part.length;
    }
  }

  /** The nodes and links shown for the chosen authority, or null if all are shown. */
  private shownRows(): ReturnType<typeof authorityRows> | null {
    const code = this.authority;
    if (code === null) return null;
    if (this.authorityRowsCache?.code !== code) this.authorityRowsCache = { code, rows: authorityRows(this.network, code) };
    return this.authorityRowsCache.rows;
  }

  /** Which features are shown, by the filter of the Differences box and by the authority, see `authorityRows`. */
  private updateFilterValues(): void {
    const { network } = this;
    const rows = this.shownRows();
    const combine = (group: Group, shown: Uint8Array | undefined, diff = this.diffValues.get(group)) =>
      shown ? Float32Array.from(group.rows, (row, i) => (shown[row] ? (diff?.[i] ?? 1) : 0)) : diff;
    this.filterValues.clear();
    for (const group of network.nodeGroups) {
      const values = combine(group, rows?.nodes);
      if (values) this.filterValues.set(group, values);
    }
    for (const group of network.linkGroups) {
      const values = combine(group, rows?.links);
      if (values) this.filterValues.set(group, values);
    }
    this.ringFilterValues = this.diffRings ? this.diffRingValues : undefined;
    if (this.diffRings && rows) {
      // The rings are in the order of the node groups
      this.ringFilterValues = Float32Array.from(network.nodeGroups.flatMap((group) => Array.from(group.rows)), (row, i) =>
        rows.nodes[row] ? this.diffRingValues[i] : 0,
      );
    }
    const context = network.context;
    this.contextFilterValues =
      context && rows
        ? {
            nodes: Float32Array.from(context.nodes.rows, (row) => rows.nodes[row]),
            links: Float32Array.from(context.links.rows, (row) => rows.links[row]),
          }
        : undefined;
    this.filterVersion++;
  }

  /** Layer props that hide the features the filter of the Differences box or the authority leaves out. */
  private filterProps(values: Float32Array | undefined): FilterProps {
    // Always with the extension, since deck.gl does not set up an extension that is added to an existing layer
    return {
      extensions: [FILTER],
      getFilterValue: values ? (_: unknown, { index }: { index: number }) => values[index] : () => 1,
      filterRange: [0.5, 1],
      updateTriggers: { getFilterValue: this.filterVersion },
    };
  }

  /** Show the nodes and links of an authority and its connections, or all for null; remembered in the URL. */
  private setAuthority(code: number | null): void {
    this.authority = code;
    writeHash({ authority: code === null ? null : String(code) });
    this.updateFilterValues();
    this.filterBasinAreas();
    this.updateLabels();
    this.updateObservationList();
    this.updateLayerCounts();
    this.render();
    this.zoomToAuthority();
  }

  /** Show the whole of the chosen authority, if any. */
  zoomToAuthority(): void {
    const bounds = this.authority === null ? null : authorityBounds(this.network, this.authority);
    if (bounds) this.map.fitBounds(bounds, { padding: this.fitPadding(), maxZoom: NODE_ZOOM });
  }

  /** The number of features of a group that are shown for the chosen authority. */
  private shownCount(group: Group, kind: "nodes" | "links"): number {
    const shown = this.shownRows()?.[kind];
    return shown ? group.rows.reduce((count, row) => count + shown[row], 0) : group.rows.length;
  }

  private updateLayerCounts(): void {
    for (const { element, count } of this.layerCounts) element.textContent = ` (${count().toLocaleString()})`;
  }

  /** Show only the Basin / areas of the Basins that are shown for the authority, or all of them. */
  private filterBasinAreas(): void {
    const { network } = this;
    const rows = this.shownRows()?.nodes;
    const ids = rows ? Array.from(network.nodeId).filter((_, row) => rows[row] && network.nodeType[row] === "Basin") : null;
    for (const id of ["basin_area", "basin_area_outline"]) {
      if (this.map.getLayer(id)) this.map.setFilter(id, ids ? areaFilter(ids) : null);
    }
    if (this.map.getLayer("basin_area_base")) {
      const base = areaFilter(this.baseAreaIds());
      this.map.setFilter("basin_area_base", ids ? ["all", base, areaFilter(ids)] : base);
    }
  }

  /**
   * Color the Basin / areas of the differing Basins in the head model by their status, or result difference,
   * if the filter of the Differences box shows them.
   */
  private colorDiffAreas(): void {
    if (!this.comparison) return;
    const { diff } = this.comparison;
    const results = this.resultColors?.basin;
    const ids = new Set([...(results?.diff.differences.keys() ?? []), ...diff.nodes.keys()]);
    for (const id of ids) {
      const row = this.network.nodeRow.get(id);
      const nodeDiff = diff.nodes.get(id);
      if (nodeDiff?.status === "removed" || row === undefined || this.network.nodeType[row] !== "Basin") continue;
      const resultDiffers = results?.diff.differences.has(id) ?? false;
      const color = !this.filter.shows(nodeDiff, resultDiffers)
        ? null
        : nodeDiff && !this.filter.hiddenStatuses.has(nodeDiff.status)
          ? DIFF_CSS[nodeDiff.status]
          : results!.css(id);
      this.map.setFeatureState({ ...BASIN_AREAS, id }, { diff: color });
    }
  }

  async initResults(): Promise<void> {
    const results = this.manifest.results;
    if (!results) return;
    // When comparing models the map shows the differences, and the panel compares the results, so only the
    // Observation nodes are colored, by how well their results fit the measurements, also compared with the base
    const kinds: Kind[] = this.comparison ? [] : ["flow", "basin"];
    if (results.observation) {
      const base = this.comparison?.base.results?.observation;
      this.observations = await Observations.load(results.observation, base, (id) => this.network.baseNodeId.get(id));
      kinds.push("observation");
    }
    if (kinds.length === 0) return;
    const frames = new ResultFrames(results);
    const none = new Int32Array(0);
    const [[flow], [basin, basinIds], [observation]] = await Promise.all([
      kinds.includes("flow") ? this.frameIndex(frames, "flow") : [none, none],
      kinds.includes("basin") ? this.frameIndex(frames, "basin") : [none, none],
      kinds.includes("observation") ? this.frameIndex(frames, "observation") : [none, none],
    ]);
    this.resultIndex = { flow, basin, basinIds, observation };
    this.frames = frames;

    const date = hashParams().get("t");
    const step = frames.times.findIndex((time) => time.toISOString().slice(0, 10) === date);
    this.timeBar = new TimeBar(
      this.root,
      results,
      frames.times,
      { step: Math.max(step, 0) },
      () => this.updateResults(),
      kinds,
      this.observations?.groups.map(({ label, choices }) => ({
        label,
        variables: Object.fromEntries(choices.map((choice) => [choice.key, choice.scale])),
      })),
    );
    await this.updateResults();
  }

  /** The index of each feature of a frame in its node or link group, or -1, and the ids of the features. */
  private async frameIndex(frames: ResultFrames, kind: Kind): Promise<[Int32Array, Int32Array]> {
    const { network } = this;
    const ids = await frames.featureIds(kind);
    const [rows, types, local] =
      kind === "flow"
        ? [network.linkRow, network.linkType, network.linkLocal]
        : [network.nodeRow, network.nodeType, network.nodeLocal];
    const type = FRAME_TYPES[kind];
    const index = ids.map((id) => {
      const row = rows.get(id);
      return row !== undefined && types[row] === type ? local[row] : -1;
    });
    return [index, ids];
  }

  /** The node or link group of a type; node types are capitalized, link types are not. */
  private group(type: string): Group | undefined {
    return [...this.network.nodeGroups, ...this.network.linkGroups].find((group) => group.type === type);
  }

  private groupLength(type: string): number {
    return this.group(type)?.rows.length ?? 0;
  }

  /** The values of an observation choice at a time step, with their index in the Observation group, or null if equal. */
  private async observationValues(
    choice: ObservationChoice,
    step: number,
  ): Promise<{ values: Float32Array; local: Int32Array | null }> {
    if (choice.metric === "difference") {
      const values = await this.frames!.frame("observation", choice.variable, step);
      return { values, local: this.resultIndex!.observation };
    }
    const group = this.group("Observation");
    const ids = group ? Array.from(group.rows, (row) => this.network.nodeId[row]) : [];
    return { values: Float32Array.from(ids, (id) => this.observations!.value(choice, id)), local: null };
  }

  /** List the shown Observation nodes by their values of the chosen way to color them, see `ObservationList`. */
  private updateObservationList(): void {
    const { observations, observationColoring: colored, timeBar } = this;
    if (!observations || !timeBar) return;
    const choice = observations.choice(timeBar.state.observation);
    // While playing, only the differences change with the time step
    const step = choice?.metric === "difference" ? timeBar.state.step : null;
    const key = [choice?.key, step, timeBar.variable("observation")?.domain, this.filterVersion].join("/");
    if (key === this.observationListKey) return;
    this.observationListKey = key;
    const group = this.group("Observation");
    const shown = group ? this.filterValues.get(group) : undefined;
    const entries: ListedObservation[] = [];
    if (choice && colored && group) {
      group.rows.forEach((row, i) => {
        if (shown && !shown[i]) return;
        const id = this.network.nodeId[row];
        const value = colored.values[i];
        const color = Number.isFinite(value) ? rgb(colored.colors.subarray(i * 4, i * 4 + 4)) : null;
        entries.push({ id, name: observations.name(id), value, color });
      });
    }
    const date = this.frames?.times[timeBar.state.step].toISOString().slice(0, 10);
    this.observationList.update(observations, choice, entries, step === null ? "" : ` on ${date}`);
  }

  private async updateResults(): Promise<void> {
    const { frames, timeBar, resultIndex } = this;
    if (!frames || !timeBar || !resultIndex) return;
    const results = this.manifest.results!;
    const token = ++this.frameToken;
    const { step, flow } = timeBar.state;
    const basin = timeBar.frames("basin");
    const choice = this.observations?.choice(timeBar.state.observation) ?? null;
    const [flowValues, basinValues, observationValues] = await Promise.all([
      flow ? frames.frame("flow", flow, step) : null,
      basin ? frames.frame(basin.kind, basin.variable, step) : null,
      choice ? this.observationValues(choice, step) : null,
    ]);
    if (token !== this.frameToken) return;

    // The variables have the color scale limits set in the time bar
    const flowVariable = timeBar.variable("flow");
    const basinVariable = timeBar.variable("basin");
    const flowScale = flowVariable ? new ColorScale(flowVariable) : null;
    const basinScale = basinVariable ? new ColorScale(basinVariable) : null;
    this.flowColoring =
      flowScale && flowValues
        ? coloring(flowScale, flowValues, resultIndex.flow, this.groupLength("flow"), token)
        : null;
    this.basinColoring =
      basinScale && basinValues
        ? coloring(basinScale, basinValues, resultIndex.basin, this.groupLength("Basin"), token)
        : null;
    const observationVariable = timeBar.variable("observation");
    this.observationColoring =
      observationVariable && observationValues
        ? coloring(
            new ColorScale(observationVariable),
            observationValues.values,
            observationValues.local,
            this.groupLength("Observation"),
            token,
          )
        : null;
    this.updateObservationList();
    this.colorBasinAreas(basinScale, basinValues);
    writeHash({ t: frames.times[step].toISOString().slice(0, 10) });
    this.panel.setStep(step);
    if (timeBar.state.substance) this.panel.setSubstance(timeBar.state.substance);
    this.updateLabels();
    this.render();

    const next = step + results.steps_per_row_group;
    if (flow) frames.prefetch("flow", flow, next);
    if (basin) frames.prefetch(basin.kind, basin.variable, next);
    if (choice?.metric === "difference") frames.prefetch("observation", choice.variable, next);
  }

  private colorBasinAreas(scale: ColorScale | null, values: Float32Array | null): void {
    this.basinAreaColors = scale && values ? { scale, values } : null;
    if (!scale || !values) {
      if (!this.basinAreasColored) return;
      this.map.removeFeatureState(BASIN_AREAS);
      this.basinAreasColored = false;
      if (this.selection?.kind === "node") this.map.setFeatureState({ ...BASIN_AREAS, id: this.selection.id }, { selected: true });
      return;
    }
    // The areas of storing Basins stay uncolored, since they would show through the flowing Basins they overlap
    this.resultIndex!.basinIds.forEach((id, i) => {
      if (!this.network.storingBasins.has(id)) this.map.setFeatureState({ ...BASIN_AREAS, id }, { color: scale.css(values[i]) });
    });
    this.basinAreasColored = true;
  }

  private async setBasemap(id: string): Promise<void> {
    this.basemap = id;
    writeHash({ base: id === defaultBasemap(this.comparison !== null) ? null : id });
    const style = await basemapStyle(id);
    if (this.basemap !== id) return;
    this.map.setStyle(style, { transformStyle: (current, next) => withOverlays(current, next, OVERLAY_SOURCES) });
    // A new style can drop feature states and layer visibility, so restore them
    this.map.once("styledata", () => {
      this.render();
      if (this.selection?.kind === "node") this.map.setFeatureState({ ...BASIN_AREAS, id: this.selection.id }, { selected: true });
      if (this.basinAreaColors) {
        this.basinAreasColored = false;
        this.colorBasinAreas(this.basinAreaColors.scale, this.basinAreaColors.values);
      }
      this.colorDiffAreas();
    });
  }

  private addMapLayers(): void {
    const { map, manifest } = this;
    map.addSource("basin_area", {
      type: "vector",
      url: `pmtiles://${fileUrl(manifest.files.basin_area)}`,
      promoteId: { basin_area: "node_id" },
    });
    map.addLayer({
      id: "basin_area",
      type: "fill",
      source: "basin_area",
      "source-layer": "basin_area",
      paint: {
        "fill-color": [
          "to-color",
          ["coalesce", ["feature-state", "color"], ["feature-state", "diff"], ["case", ["boolean", ["feature-state", "selected"], false], OUTLINE_CSS, "#f7f7f7"]],
        ],
        // Unfilled as in QGIS; transparent fills are still found by queryRenderedFeatures for clicks. The selected
        // area keeps its color, or is lightly filled to keep the map below visible
        "fill-opacity": [
          "case",
          ["!=", ["feature-state", "color"], null],
          0.75,
          ["!=", ["feature-state", "diff"], null],
          0.35,
          ["boolean", ["feature-state", "selected"], false],
          0.15,
          0,
        ],
      },
    });
    map.addLayer({
      id: "basin_area_outline",
      type: "line",
      source: "basin_area",
      "source-layer": "basin_area",
      minzoom: BASIN_OUTLINE_MIN_ZOOM,
      paint: {
        "line-color": "#000",
        "line-width": ["interpolate", ["linear"], ["zoom"], BASIN_OUTLINE_MIN_ZOOM, 0.3, 12, 1.36],
        "line-opacity": ["interpolate", ["linear"], ["zoom"], BASIN_OUTLINE_MIN_ZOOM, 0.4, 11, 1],
      },
    });
    this.addBaseAreas();
    // A layer of its own, on top of the edges of the areas it borders or overlaps
    map.addLayer({
      id: "basin_area_selected",
      type: "line",
      source: "basin_area",
      "source-layer": "basin_area",
      filter: this.selectedAreaFilter(),
      paint: {
        "line-color": OUTLINE_CSS,
        "line-width": ["interpolate", ["linear"], ["zoom"], BASIN_OUTLINE_MIN_ZOOM, 2, 12, 3],
      },
    });
    this.colorDiffAreas();
    this.filterBasinAreas();
    if (manifest.files.waterboards) {
      map.addSource("waterboards", { type: "geojson", data: fileUrl(manifest.files.waterboards) });
      map.addLayer({
        id: "waterboards",
        type: "line",
        source: "waterboards",
        paint: { "line-color": "#333", "line-width": 1.5, "line-dasharray": [4, 2] },
      });
    }
  }

  /** The ids in the base model of the removed and changed Basin / areas. */
  private baseAreaIds(): number[] {
    return [...(this.comparison?.diff.nodes ?? [])]
      .filter(([, diff]) => diff.status === "removed" || diff.changes.includes("Basin / area"))
      .flatMap(([id]) => this.network.baseNodeId.get(id) ?? []);
  }

  /** The outlines of the removed and changed Basin / areas in the base model. */
  private addBaseAreas(): void {
    if (!this.comparison) return;
    const ids = this.baseAreaIds();
    this.map.addSource("basin_area_base", {
      type: "vector",
      url: `pmtiles://${fileUrl(this.comparison.base.files.basin_area)}`,
    });
    this.map.addLayer({
      id: "basin_area_base",
      type: "line",
      source: "basin_area_base",
      "source-layer": "basin_area",
      filter: areaFilter(ids),
      paint: { "line-color": DIFF_CSS.removed, "line-width": 2, "line-dasharray": [2, 1] },
    });
  }

  private nodeLayer(group: Group) {
    const common = {
      data: group.data,
      visible: this.visible.get(group.type),
      ...this.filterProps(this.filterValues.get(group)),
      pickable: true,
    };
    const color = NODE_STYLES[group.type] ?? DEFAULT_NODE_COLOR;
    if (this.map.getZoom() < NODE_ICON_MIN_ZOOM) {
      // Another id than the icons, since deck.gl would carry the state of an IconLayer over to a ScatterplotLayer
      return new ScatterplotLayer({
        ...common,
        id: `dot-${group.type}`,
        getFillColor: color,
        // White dots, like those of LevelBoundary, need an outline on a light base map
        stroked: color.every((c) => c > 200),
        getLineColor: [0, 0, 0],
        lineWidthUnits: "pixels",
        getLineWidth: 0.5,
        radiusUnits: "meters",
        getRadius: NODE_DOT_RADIUS_M,
        radiusMinPixels: NODE_DOT_PX[0],
        radiusMaxPixels: NODE_DOT_PX[1],
      });
    }
    if (group.type in this.icons.mapping) {
      return new IconLayer({
        ...common,
        id: `node-${group.type}`,
        iconAtlas: this.icons.atlas,
        iconMapping: this.icons.mapping,
        getIcon: () => group.type,
        sizeUnits: "meters",
        getSize: NODE_ICON_SIZE_M,
        sizeMinPixels: 6,
        sizeMaxPixels: NODE_ICON_SIZE_PX,
      });
    }
    // Node types without an icon, or when the icons failed to load
    return new ScatterplotLayer({
      ...common,
      id: `node-${group.type}`,
      getFillColor: color,
      getLineColor: [0, 0, 0],
      stroked: true,
      lineWidthUnits: "pixels",
      getLineWidth: 0.5,
      radiusUnits: "meters",
      getRadius: NODE_ICON_SIZE_M / 2,
      radiusMinPixels: 2,
      radiusMaxPixels: NODE_ICON_SIZE_PX / 2,
    });
  }

  /** The width in pixels of the links of a group, per link when the width shows the flow. */
  private linkWidth(group: Group): number | Float32Array {
    const coloring = group.type === "flow" ? this.flowColoring : null;
    const flowStyle: FlowStyle | null = coloring ? (this.timeBar?.state.flowStyle ?? "color") : null;
    if (coloring && flowStyle === "width") return coloring.widths;
    // Colored links are wider, so the color is visible
    return flowStyle === "color" || this.diffColors.get(group) ? 2 * LINK_WIDTH_PX : LINK_WIDTH_PX;
  }

  private linkLayer(group: Group) {
    const coloring = group.type === "flow" ? this.flowColoring : null;
    const flowStyle: FlowStyle | null = coloring ? (this.timeBar?.state.flowStyle ?? "color") : null;
    const style = LINK_STYLES[group.type] ?? DEFAULT_LINK_STYLE;
    const diffColors = this.diffColors.get(group);
    const width = this.linkWidth(group);
    const filter = this.filterProps(this.filterValues.get(group));
    return new PathLayer({
      id: `link-${group.type}`,
      data: group.data,
      _pathType: "open",
      positionFormat: "XY",
      visible: this.visible.get(group.type),
      getColor: coloring && flowStyle === "color" ? colorAt(coloring.colors) : diffColors ? colorAt(diffColors) : style.color,
      widthUnits: "pixels",
      getWidth: typeof width === "number" ? width : (_: unknown, { index }: { index: number }) => width[index],
      widthMinPixels: typeof width === "number" ? 1 : 0,
      ...filter,
      updateTriggers: {
        ...filter.updateTriggers,
        getColor: [coloring?.version, flowStyle],
        getWidth: [coloring?.version, flowStyle],
      },
      extensions: [...filter.extensions, ...(style.dashed ? DASHED : [])],
      ...(style.dashed ? { getDashArray: DASH_ARRAY, dashJustified: true } : {}),
      pickable: true,
    });
  }

  /** Direction arrows halfway along each link, as the QGIS plugin draws them. */
  private arrowLayer(group: Group) {
    const diffColors = this.diffColors.get(group);
    return new IconLayer({
      id: `arrow-${group.type}`,
      data: group.arrows!,
      visible: this.visible.get(group.type) && this.map.getZoom() >= ARROW_MIN_ZOOM,
      iconAtlas: this.icons.atlas,
      iconMapping: this.icons.mapping,
      getIcon: () => ARROW_ICON,
      ...this.filterProps(this.filterValues.get(group)),
      getColor: diffColors ? colorAt(diffColors) : (LINK_STYLES[group.type] ?? DEFAULT_LINK_STYLE).color,
      sizeUnits: "meters",
      getSize: ARROW_SIZE_M,
      sizeMaxPixels: ARROW_SIZE_PX,
    });
  }

  /**
   * Flow values next to the links in view, only when zoomed in far enough to avoid clutter. Labels that would
   * overlap the label of a larger flow are left out.
   */
  private updateLabels(): void {
    const coloring = this.flowColoring;
    const flow = this.group("flow");
    const labels: Label[] = [];
    if (coloring && flow && this.visible.get("flow") && this.map.getZoom() >= LABEL_MIN_ZOOM) {
      const bounds = this.map.getBounds();
      const positions = flow.arrows!.attributes.getPosition.value;
      const shown = this.filterValues.get(flow);
      const candidates: number[] = [];
      for (let i = 0; i < flow.rows.length; i++) {
        if (shown && !shown[i]) continue;
        if (Number.isFinite(coloring.values[i]) && bounds.contains([positions[2 * i], positions[2 * i + 1]])) candidates.push(i);
      }
      candidates.sort((a, b) => Math.abs(coloring.values[b]) - Math.abs(coloring.values[a]));
      const grid = new LabelGrid();
      const [padX, padY] = LABEL_PADDING_PX;
      for (const i of candidates) {
        if (labels.length >= MAX_LABELS) break;
        const position: [number, number] = [positions[2 * i], positions[2 * i + 1]];
        const text = formatLabel(coloring.values[i]);
        const { x, y } = this.map.project(position);
        const halfWidth = (text.length * LABEL_CHAR_PX) / 2 + padX;
        const centerY = y + LABEL_OFFSET_PX[1];
        const box: [number, number, number, number] = [
          x - halfWidth,
          centerY - LABEL_SIZE_PX / 2 - padY,
          x + halfWidth,
          centerY + LABEL_SIZE_PX / 2 + padY,
        ];
        if (grid.place(box)) labels.push({ position, text });
      }
    }
    // A new array makes deck.gl rebuild the layer, so keep the old one if both are empty
    if (labels.length > 0 || this.labels.length > 0) this.labels = labels;
  }

  private labelLayer() {
    return new TextLayer<Label>({
      id: "flow-labels",
      data: this.labels,
      getPosition: (label) => label.position,
      getText: (label) => label.text,
      getSize: LABEL_SIZE_PX,
      getColor: [20, 20, 20],
      getPixelOffset: LABEL_OFFSET_PX,
      fontFamily: "system-ui, sans-serif",
      background: true,
      getBackgroundColor: [255, 255, 255, 210],
      backgroundPadding: LABEL_PADDING_PX,
    });
  }

  /** The unchanged features when comparing models, faint for context; they can be clicked for details. */
  private contextLayers() {
    const context = this.network.context;
    if (!context) return [];
    const visible = this.visible.get("unchanged");
    return [
      new PathLayer({
        id: "context-link",
        data: context.links.data,
        ...this.filterProps(this.contextFilterValues?.links),
        _pathType: "open",
        positionFormat: "XY",
        visible,
        getColor: CONTEXT_COLOR,
        widthUnits: "pixels",
        getWidth: CONTEXT_LINK_WIDTH_PX,
        pickable: true,
      }),
      new ScatterplotLayer({
        id: "context-node",
        data: context.nodes.data,
        ...this.filterProps(this.contextFilterValues?.nodes),
        visible,
        getFillColor: CONTEXT_COLOR,
        radiusUnits: "meters",
        getRadius: NODE_ICON_SIZE_M / 4,
        radiusMinPixels: 1.5,
        radiusMaxPixels: NODE_ICON_SIZE_PX / 4,
        pickable: true,
      }),
    ];
  }

  /** Whether the differing nodes have rings under their icons, or are zoomed out and have dots on top. */
  private showRings(): boolean {
    return this.map.getZoom() >= DIFF_RING_MIN_ZOOM;
  }

  /** Rings in the status color around the differing nodes, or dots when zoomed out. */
  private ringLayer() {
    if (!this.diffRings) return [];
    const rings = this.showRings();
    return [
      new ScatterplotLayer({
        id: "diff-rings",
        data: this.diffRings,
        stroked: rings,
        filled: !rings,
        lineWidthUnits: "pixels",
        getLineWidth: 3,
        radiusUnits: rings ? "meters" : "pixels",
        getRadius: rings ? NODE_ICON_SIZE_M * DIFF_RING_SCALE : DIFF_DOT_PX,
        radiusMinPixels: rings ? 6 : 0,
        radiusMaxPixels: rings ? NODE_ICON_SIZE_PX * DIFF_RING_SCALE : DIFF_DOT_PX,
        ...this.filterProps(this.ringFilterValues),
      }),
    ];
  }

  /** The features with an outline: the selected one, and the hovered one, fainter. */
  private outlined(): { feature: Selection; name: string; opacity: number }[] {
    const { selection, hovered } = this;
    const outlined = selection ? [{ feature: selection, name: "selected", opacity: 1 }] : [];
    if (hovered && (hovered.kind !== selection?.kind || hovered.id !== selection.id)) {
      outlined.push({ feature: hovered, name: "hovered", opacity: HOVER_OPACITY });
    }
    return outlined;
  }

  /** A red ring with a white edge around the outlined nodes, on top of the other nodes and the status rings. */
  private nodeOutlineLayers() {
    const { network } = this;
    return this.outlined().flatMap(({ feature, name, opacity }) => {
      const row = feature.kind === "node" ? network.nodeRow.get(feature.id) : undefined;
      if (row === undefined) return [];
      const lines: [string, Color, number][] = [
        ["casing", OUTLINE_CASING, OUTLINE_PX + 2 * OUTLINE_CASING_PX],
        ["line", OUTLINE, OUTLINE_PX],
      ];
      return lines.map(
        ([part, color, width]) =>
          new ScatterplotLayer<number>({
            id: `${name}-node-${part}`,
            data: [row],
            getPosition: (nodeRow) => [network.nodeX[nodeRow], network.nodeY[nodeRow]],
            opacity,
            stroked: true,
            filled: false,
            lineWidthUnits: "pixels",
            getLineWidth: width,
            getLineColor: color,
            radiusUnits: "meters",
            getRadius: NODE_ICON_SIZE_M * OUTLINE_RING_SCALE,
            radiusMinPixels: 9,
            radiusMaxPixels: NODE_ICON_SIZE_PX * OUTLINE_RING_SCALE + 3,
          }),
      );
    });
  }

  /** A red band with a white edge along the outlined links, below the links, so they keep their colors. */
  private linkOutlineLayers() {
    const { network } = this;
    return this.outlined().flatMap(({ feature, name, opacity }) => {
      const row = feature.kind === "link" ? network.linkRow.get(feature.id) : undefined;
      if (row === undefined) return [];
      const local = network.linkLocal[row];
      const group = local < 0 ? undefined : this.group(network.linkType[row]);
      const widths = group ? this.linkWidth(group) : CONTEXT_LINK_WIDTH_PX;
      const width = Math.max(1, typeof widths === "number" ? widths : widths[local]);
      const lines: [string, Color, number][] = [
        ["casing", OUTLINE_CASING, width + 2 * (OUTLINE_PX + OUTLINE_CASING_PX)],
        ["line", OUTLINE, width + 2 * OUTLINE_PX],
      ];
      return lines.map(
        ([part, color, lineWidth]) =>
          new PathLayer<number>({
            id: `${name}-link-${part}`,
            data: [row],
            getPath: (linkRow) => network.linkCoords[linkRow] as number[],
            _pathType: "open",
            positionFormat: "XY",
            opacity,
            getColor: color,
            widthUnits: "pixels",
            getWidth: lineWidth,
            capRounded: true,
            jointRounded: true,
          }),
      );
    });
  }

  private hover(info: PickingInfo): void {
    const hovered = this.picked(info);
    if (sameSelection(hovered, this.hovered)) return;
    this.hovered = hovered;
    // A pointer over what a click selects; MapLibre shows its own cursor while the map is dragged
    this.map.getCanvas().style.cursor = hovered ? "pointer" : "";
    // The names for the tooltips are read once they are of use
    if (hovered && !this.names) void this.loadSearchIndex();
    this.render();
  }

  /** The Observation nodes colored by how well their results fit the measurements, on top of the other nodes. */
  private observationLayer() {
    const colored = this.observationColoring;
    const group = this.group("Observation");
    if (!colored || !group) return [];
    const radius = FIT_RADIUS_PX[this.map.getZoom() >= NODE_ICON_MIN_ZOOM ? 1 : 0];
    const filter = this.filterProps(this.filterValues.get(group));
    return [
      new ScatterplotLayer({
        id: "fit-Observation",
        data: group.data,
        visible: this.visible.get(group.type),
        getFillColor: colorAt(colored.colors),
        stroked: true,
        getLineColor: INK,
        lineWidthUnits: "pixels",
        getLineWidth: 1,
        radiusUnits: "pixels",
        getRadius: (_: unknown, { index }: { index: number }) =>
          Number.isFinite(colored.values[index]) ? radius : radius / 2,
        ...filter,
        updateTriggers: { ...filter.updateTriggers, getFillColor: colored.version, getRadius: [colored.version, radius] },
        pickable: true,
      }),
    ];
  }

  private zoomDetail(): string {
    const zoom = this.map.getZoom();
    return [ARROW_MIN_ZOOM, LABEL_MIN_ZOOM, DIFF_RING_MIN_ZOOM, NODE_ICON_MIN_ZOOM].map((min) => zoom >= min).join();
  }

  private render(): void {
    const { network } = this;
    this.detail = this.zoomDetail();
    const rings = this.showRings();
    // The Observation nodes colored by their fit replace their icons, on top of the other nodes and status dots
    const nodeGroups = network.nodeGroups.filter((g) => !(this.observationColoring && g.type === "Observation"));
    this.overlay.setProps({
      layers: [
        ...this.contextLayers(),
        ...this.linkOutlineLayers(),
        ...network.linkGroups.map((g) => this.linkLayer(g)),
        ...network.linkGroups.map((g) => this.arrowLayer(g)),
        ...(rings ? this.ringLayer() : []),
        ...nodeGroups.map((g) => this.nodeLayer(g)),
        ...(rings ? [] : this.ringLayer()),
        ...this.observationLayer(),
        ...this.nodeOutlineLayers(),
        this.labelLayer(),
      ],
    });
    for (const id of ["basin_area", "basin_area_outline", "basin_area_base", "basin_area_selected"]) {
      if (this.map.getLayer(id)) {
        this.map.setLayoutProperty(id, "visibility", this.visible.get("basin_area") ? "visible" : "none");
      }
    }
    if (this.map.getLayer("waterboards")) {
      this.map.setLayoutProperty("waterboards", "visibility", this.visible.get("waterboards") ? "visible" : "none");
    }
  }

  /** Map a deck.gl pick back to a node or link. */
  private picked(info: PickingInfo): Selection | null {
    if (!info.layer || info.index < 0) return null;
    const context = this.network.context;
    if (context && info.layer.id === "context-node") {
      return { kind: "node", id: this.network.nodeId[context.nodes.rows[info.index]] };
    }
    if (context && info.layer.id === "context-link") {
      return { kind: "link", id: this.network.linkId[context.links.rows[info.index]] };
    }
    const [kind, type] = info.layer.id.split(/-(.*)/s);
    if (kind === "node" || kind === "dot" || kind === "fit") {
      const group = this.network.nodeGroups.find((g) => g.type === type);
      return group ? { kind: "node", id: this.network.nodeId[group.rows[info.index]] } : null;
    }
    const group = this.network.linkGroups.find((g) => g.type === type);
    return group ? { kind: "link", id: this.network.linkId[group.rows[info.index]] } : null;
  }

  private tooltip(info: PickingInfo) {
    const selection = this.picked(info);
    if (!selection) return null;
    const { network } = this;
    const value = (coloring: Coloring | null, kind: "flow" | "basin") => {
      const variable = this.timeBar?.variable(kind);
      if (!coloring || !variable) return "";
      return `\n${variable.label}: ${formatNumber(coloring.values[info.index])} ${variable.units}`;
    };
    const diffs = selection.kind === "node" ? this.comparison?.diff.nodes : this.comparison?.diff.links;
    const diff = diffs?.get(selection.id);
    const result = describeResult(this.comparison?.diff.results?.[selection.kind === "node" ? "basin" : "flow"], selection.id);
    const status = (diff ? `\n${describeDiff(diff)}` : "") + (result ? `\n${result}` : "");
    if (selection.kind === "node") {
      const nodeType = network.nodeType[network.nodeRow.get(selection.id)!];
      const extra =
        nodeType === "Basin"
          ? value(this.basinColoring, "basin")
          : nodeType === "Observation"
            ? this.observationTooltip(selection.id, info.index)
            : "";
      // The tooltip of an Observation node has its name already
      const name = nodeType === "Observation" ? "" : this.nameLine("node", selection.id);
      return { text: `${nodeType} ${idLabel(selection.id)}${name}${extra}${status}` };
    }
    const row = network.linkRow.get(selection.id)!;
    const extra = network.linkType[row] === "flow" ? value(this.flowColoring, "flow") : "";
    const ends = `${this.nodeLabel(network.fromNodeId[row])} → ${this.nodeLabel(network.toNodeId[row])}`;
    return {
      text: `${network.linkType[row]} link ${idLabel(selection.id)}${this.nameLine("link", selection.id)}\n${ends}${extra}${status}`,
    };
  }

  /** A line with the name of a feature, once the names are read, see `hover`. */
  private nameLine(kind: FeatureKind, id: number): string {
    const name = this.names?.name(kind, id);
    return name ? `\n${name}` : "";
  }

  /** The type and id of a node, as in the panel. */
  private nodeLabel(id: number): string {
    const row = this.network.nodeRow.get(id);
    return row === undefined ? idLabel(id) : `${this.network.nodeType[row]} ${idLabel(id)}`;
  }

  /** The name of an Observation node, and its value of the chosen way to color the Observation nodes. */
  private observationTooltip(id: number, index: number): string {
    const { observations, observationColoring: colored } = this;
    if (!observations) return "";
    const name = observations.name(id);
    const choice = observations.choice(this.timeBar?.state.observation ?? null);
    const lines = name ? [name] : [];
    if (choice && colored) lines.push(`${observations.label(choice)}: ${observations.describe(choice, id, colored.values[index])}`);
    return lines.map((line) => `\n${line}`).join("");
  }

  private onClick(event: maplibregl.MapMouseEvent): void {
    const info = this.overlay.pickObject({ x: event.point.x, y: event.point.y, radius: 4 });
    const picked = info ? this.picked(info) : null;
    if (picked) return this.select(picked, true);
    if (this.visible.get("basin_area") && this.map.getLayer("basin_area")) {
      const [area] = this.map.queryRenderedFeatures(event.point, { layers: ["basin_area"] });
      if (area?.id !== undefined) return this.select({ kind: "node", id: Number(area.id) }, true);
    }
    this.select(null);
  }

  /** Escape closes the panel, unless it is for a dialog, a list or a field, which it closes or leaves. */
  private onKey(event: KeyboardEvent): void {
    if (event.key !== "Escape" || event.defaultPrevented || !this.selection) return;
    if (takesText(event.target) || event.target instanceof HTMLSelectElement || document.querySelector("dialog[open]")) return;
    this.select(null);
  }

  /** A link that selects a feature and zooms to it, or opens the viewer on it in a new tab. */
  private featureLink(selection: Selection, text: string): HTMLAnchorElement {
    return actionLink(text, selectionHref(this.network, selection), () => {
      this.select(selection, true);
      this.zoomTo(selection);
    });
  }

  /** The Basin / area of the selected node, if any. */
  private selectedAreaFilter(): maplibregl.ExpressionSpecification {
    return areaFilter(this.selection?.kind === "node" ? [this.selection.id] : []);
  }

  selected(): Selection | null {
    return this.selection;
  }

  /**
   * Select a feature, or none. With `visit`, for a feature the user went to, the browser goes back to the feature
   * and the view before it; closing the panel is not a step in its history.
   */
  select(selection: Selection | null, visit = false): void {
    const previous = this.selection;
    if (previous?.kind === "node") {
      this.map.setFeatureState({ ...BASIN_AREAS, id: previous.id }, { selected: false });
    }
    this.selection = selection;
    if (selection?.kind === "node") {
      this.map.setFeatureState({ ...BASIN_AREAS, id: selection.id }, { selected: true });
    }
    if (this.map.getLayer("basin_area_selected")) this.map.setFilter("basin_area_selected", this.selectedAreaFilter());
    writeHash(selectionParams(this.network, selection), visit && selection !== null && !sameSelection(previous, selection));
    this.render();
    if (selection) this.panel.show(selection);
    else this.panel.hide();
  }

  zoomTo(selection: Selection): void {
    const { network } = this;
    if (selection.kind === "node") {
      const row = network.nodeRow.get(selection.id);
      if (row === undefined) return;
      if (network.nodeType[row] === "Basin") {
        this.map.fitBounds(this.basinBounds(selection.id, row), { padding: this.fitPadding(), maxZoom: NODE_ZOOM });
        return;
      }
      // An offset rather than padding, which MapLibre would keep for later moves
      const { right, bottom } = this.panelPadding();
      this.map.flyTo({
        center: [network.nodeX[row], network.nodeY[row]],
        zoom: Math.max(this.map.getZoom(), NODE_ZOOM),
        offset: [-right / 2, -bottom / 2],
      });
      return;
    }
    const row = network.linkRow.get(selection.id);
    if (row === undefined) return;
    const bounds = new maplibregl.LngLatBounds();
    for (const nodeId of [network.fromNodeId[row], network.toNodeId[row]]) {
      const nodeRow = network.nodeRow.get(nodeId);
      if (nodeRow !== undefined) bounds.extend([network.nodeX[nodeRow], network.nodeY[nodeRow]]);
    }
    if (bounds.isEmpty()) return;
    this.map.fitBounds(bounds, { padding: this.fitPadding(), maxZoom: 15 });
  }

  /**
   * The extent of a Basin: its node, the nodes it exchanges water with, which are along its edge, and its area as far
   * as the map has read it. So a lake is shown whole, where zooming in on its node would show only water.
   */
  private basinBounds(id: number, row: number): maplibregl.LngLatBounds {
    const { network } = this;
    const bounds = new maplibregl.LngLatBounds();
    const extend = (nodeRow: number | undefined) => {
      if (nodeRow !== undefined) bounds.extend([network.nodeX[nodeRow], network.nodeY[nodeRow]]);
    };
    extend(row);
    network.linkType.forEach((type, link) => {
      if (type !== "flow") return;
      if (network.fromNodeId[link] === id) extend(network.nodeRow.get(network.toNodeId[link]));
      if (network.toNodeId[link] === id) extend(network.nodeRow.get(network.fromNodeId[link]));
    });
    if (this.map.getSource(BASIN_AREAS.source)) {
      const filter: maplibregl.FilterSpecification = ["==", ["get", "node_id"], id];
      for (const { geometry } of this.map.querySourceFeatures(BASIN_AREAS.source, { ...BASIN_AREAS, filter })) {
        const rings = geometry.type === "Polygon" ? geometry.coordinates : geometry.type === "MultiPolygon" ? geometry.coordinates.flat() : [];
        for (const [x, y] of rings.flat()) bounds.extend([x, y]);
      }
    }
    return bounds;
  }

  /** Room around bounds to zoom to, beside the boxes over the map. */
  private fitPadding(): maplibregl.PaddingOptions {
    const rect = (selector: string) => this.root.querySelector(selector)?.getBoundingClientRect() ?? null;
    const boxes = { panel: this.panel.rect(), controls: rect(".controls"), timebar: rect(".timebar") };
    return fitPadding(this.map.getContainer().getBoundingClientRect(), boxes, FIT_PADDING_PX);
  }

  /** The part of the map the panel covers, so features are zoomed to beside it. */
  private panelPadding(): { right: number; bottom: number } {
    return panelCover(this.panel.rect(), this.map.getContainer().getBoundingClientRect());
  }

  /** A header with a checkbox that toggles all layers below it, which follows their state. */
  private layerSection(title: string, layers: LayerRow[]): HTMLElement[] {
    const all = el("input");
    all.type = "checkbox";
    all.title = `Show or hide all ${title.toLowerCase()}`;
    const inputs = layers.map(() => el("input"));
    const sync = () => {
      const shown = layers.filter(({ key }) => this.visible.get(key)).length;
      all.checked = shown === layers.length;
      all.indeterminate = shown > 0 && shown < layers.length;
    };
    all.addEventListener("change", () => {
      layers.forEach(({ key }, i) => {
        this.visible.set(key, all.checked);
        inputs[i].checked = all.checked;
      });
      all.indeterminate = false;
      this.showLayers();
    });
    const rows = layers.map(({ key, label, symbol, count }, i) => {
      const input = inputs[i];
      input.type = "checkbox";
      input.checked = this.visible.get(key) ?? false;
      input.addEventListener("change", () => {
        this.visible.set(key, input.checked);
        sync();
        this.showLayers();
      });
      const row = el("label");
      row.append(input);
      if (symbol) row.append(symbol);
      const element = el("span", { className: "count" });
      if (count) this.layerCounts.push({ element, count });
      row.append(el("span", {}, label, element));
      return row;
    });
    sync();
    return [el("label", { className: "section" }, all, el("h4", {}, title)), ...rows];
  }

  /** Draw the chosen layers, and remember in the URL which are not shown or hidden by default. */
  private showLayers(): void {
    writeHash(visibilityParams(this.visible, this.defaultVisible));
    this.updateLabels();
    this.render();
  }

  /** Write the choices that stay as they are when the browser goes back to an earlier feature. */
  syncHash(): void {
    const step = this.timeBar?.state.step;
    writeHash({
      authority: this.authority === null ? null : String(this.authority),
      base: this.basemap === defaultBasemap(this.comparison !== null) ? null : this.basemap,
      ...visibilityParams(this.visible, this.defaultVisible),
      ...(step === undefined || !this.frames ? {} : { t: this.frames.times[step].toISOString().slice(0, 10) }),
    });
  }

  private nodeSymbol(nodeType: string): HTMLElement {
    const png = nodeIconPng(nodeType);
    if (png && nodeType in this.icons.mapping) {
      return el("img", { className: "symbol", src: png, alt: "" });
    }
    const swatch = el("span", { className: "swatch" });
    swatch.style.background = rgb(NODE_STYLES[nodeType] ?? DEFAULT_NODE_COLOR);
    return swatch;
  }

  private linkSymbol(linkType: string): HTMLElement {
    const style = LINK_STYLES[linkType] ?? DEFAULT_LINK_STYLE;
    const symbol = el("span", { className: "line-swatch" });
    symbol.style.borderTop = `2px ${style.dashed ? "dashed" : "solid"} ${rgb(style.color)}`;
    return symbol;
  }

  /** A choice of the authority whose nodes and links are shown, see `setAuthority`. */
  private authorityControl(): HTMLElement[] {
    const title = "Show the nodes and links of one authority, with the links to other authorities and their nodes";
    const select = el("select", { className: "authority", title, ariaLabel: "Water authority" });
    select.append(
      new Option("All", "", false, this.authority === null),
      ...networkAuthorities(this.network).map(
        (code) => new Option(authorityName(code), String(code), false, code === this.authority),
      ),
    );
    select.addEventListener("change", () => this.setAuthority(select.value === "" ? null : Number(select.value)));
    return [el("h4", {}, "Water authority"), select];
  }

  private layerControl(): HTMLDetailsElement {
    const { network } = this;
    const details = el("details", { className: "layers" });
    // On phones the list would cover most of the map, and when comparing it would leave the differences little room
    details.open = !this.comparison && !matchMedia("(max-width: 600px)").matches;
    details.append(el("summary", {}, "Layers"), ...this.authorityControl());
    const nodes = network.nodeGroups.map((group) => ({
      key: group.type,
      label: group.type,
      symbol: this.nodeSymbol(group.type),
      count: () => this.shownCount(group, "nodes"),
    }));
    const links = network.linkGroups.map((group) => ({
      key: group.type,
      label: group.type,
      symbol: this.linkSymbol(group.type),
      count: () => this.shownCount(group, "links"),
    }));
    details.append(
      ...this.layerSection("Nodes", nodes),
      ...this.layerSection("Links", links),
      ...this.layerSection("Areas", [
        { key: "basin_area", label: "Basin / area", symbol: el("span", { className: "area-swatch" }) },
        ...(this.manifest.files.waterboards ? [{ key: "waterboards", label: "Water boards" }] : []),
      ]),
    );
    const context = this.network.context;
    if (context) {
      const symbol = el("span", { className: "swatch" });
      symbol.style.background = rgb(CONTEXT_COLOR);
      const count = () => context.nodes.rows.length + context.links.rows.length;
      details.append(...this.layerSection("Comparison", [{ key: "unchanged", label: "Unchanged", symbol, count }]));
    }
    const basemap = el("select", { className: "basemap", ariaLabel: "Base map" });
    basemap.append(...Object.entries(BASEMAPS).map(([id, { label }]) => new Option(label, id, false, id === this.basemap)));
    basemap.addEventListener("change", () => {
      this.setBasemap(basemap.value).catch((error) => console.error("Failed to change the base map", error));
    });
    details.append(el("h4", {}, "Base map"), basemap);
    this.updateLayerCounts();
    return details;
  }

  /** The search for nodes and links, by id, name or code, and for places. */
  private searchControl(): HTMLElement {
    const search = new SearchBox(
      {
        features: (query) => this.searchFeatures(query),
        places: (query, signal) => this.searchPlaces(query, signal),
      },
      {
        placeholder: "Search nodes, links and places",
        title:
          "Search nodes and links by id, name or code, and towns. " +
          "Prefix an id with n or l to search only nodes or links, e.g. l200001",
        prepare: () => void this.loadSearchIndex(),
      },
    );
    return search.element;
  }

  private loadSearchIndex(): Promise<TextIndex | null> {
    this.searchIndex ??= loadSearchIndex(this.manifest, this.comparison)
      .then((index) => (this.names = index))
      .catch((error) => {
        // The ids can still be searched
        console.warn("Failed to read the names and codes of the nodes and links", error);
        return null;
      });
    return this.searchIndex;
  }

  /** The nodes and links with the id of the query, then those whose name or code matches it, see `TextIndex`. */
  private async searchFeatures(query: string): Promise<SearchResults> {
    const rows = { node: this.network.nodeRow, link: this.network.linkRow };
    // Node and link ids overlap, so "n12" or "l12" restricts the search
    const parsed = parseId(query);
    const byId: Selection[] = [];
    for (const kind of ["node", "link"] as const) {
      if (parsed && (parsed.kind ?? kind) === kind && rows[kind].has(parsed.id)) byId.push({ kind, id: parsed.id });
    }
    const index = await this.loadSearchIndex();
    const listed = (kind: FeatureKind, id: number) => byId.some((selection) => selection.kind === kind && selection.id === id);
    const matches = (index?.search(query) ?? []).filter(({ kind, id }) => rows[kind].has(id) && !listed(kind, id));
    const options = [
      ...byId.map(({ kind, id }) => this.featureOption({ kind, id }, index?.name(kind, id) ?? "")),
      ...matches.slice(0, Math.max(0, MAX_SEARCH_FEATURES - byId.length)).map(({ kind, id, column, value }) =>
        // The value first, since the list is too narrow for most column names
        this.featureOption({ kind, id }, column === "name" ? value : `${value} · ${column}`),
      ),
    ];
    return { options, more: byId.length + matches.length - options.length };
  }

  private featureOption(selection: Selection, detail: string): SearchOption {
    const { network } = this;
    const isNode = selection.kind === "node";
    const type = isNode
      ? network.nodeType[network.nodeRow.get(selection.id)!]
      : network.linkType[network.linkRow.get(selection.id)!];
    return {
      label: `${type}${isNode ? "" : " link"} ${idLabel(selection.id)}`,
      detail,
      symbol: isNode ? this.nodeSymbol(type) : this.linkSymbol(type),
      choose: () => {
        this.select(selection, true);
        this.zoomTo(selection);
      },
    };
  }

  private async searchPlaces(query: string, signal: AbortSignal): Promise<SearchResults> {
    const places = await findPlaces(query, signal);
    const options = places.map((place) => ({
      label: place.name,
      detail: PLACE_TYPES[place.type],
      symbol: icon(PIN_ICON),
      choose: () => void this.goToPlace(place),
    }));
    return { options, more: 0 };
  }

  /** Show the whole of a place, or its center if its outline is not found. */
  private async goToPlace(place: Place): Promise<void> {
    const bounds = await placeBounds(place).catch((error) => {
      console.warn(`Failed to find the outline of ${place.name}`, error);
      return null;
    });
    if (bounds) {
      this.map.fitBounds(bounds, { padding: this.fitPadding(), maxZoom: PLACE_MAX_ZOOM });
      return;
    }
    const { right, bottom } = this.panelPadding();
    this.map.flyTo({ center: place.center, zoom: PLACE_ZOOM, offset: [-right / 2, -bottom / 2] });
  }
}

/**
 * The extent of the differing nodes, and of the nodes of differing links. Differences in results only spread
 * downstream of a change, so they are left out, unless there are no other differences.
 */
function diffBounds(network: Network, diff: ModelDiff): [number, number, number, number] | null {
  const bounds = new maplibregl.LngLatBounds();
  const extend = (nodeRow: number | undefined) => {
    if (nodeRow !== undefined) bounds.extend([network.nodeX[nodeRow], network.nodeY[nodeRow]]);
  };
  const networkChanged = diff.nodes.size > 0 || diff.links.size > 0;
  const nodeIds = networkChanged ? diff.nodes.keys() : (diff.results?.basin.differences.keys() ?? []);
  const linkIds = networkChanged ? diff.links.keys() : (diff.results?.flow.differences.keys() ?? []);
  for (const id of nodeIds) extend(network.nodeRow.get(id));
  for (const id of linkIds) {
    const row = network.linkRow.get(id);
    if (row === undefined) continue;
    extend(network.nodeRow.get(network.fromNodeId[row]));
    extend(network.nodeRow.get(network.toNodeId[row]));
  }
  return bounds.isEmpty() ? null : (bounds.toArray().flat() as [number, number, number, number]);
}

const COMMIT_URL = "https://github.com/Deltares/Ribasim-NL/commit/";
// Remembers in this browser that the banner about preliminary results was hidden
const PRELIMINARY_KEY = "ribasim-viewer-preliminary-hidden";
// A warning triangle
const WARNING_ICON = "M8 1.5 15 14H1ZM8 6.2v3.6M8 11.6v.6";

/** A banner that says the results are preliminary, or null if the user has hidden it before. */
function preliminaryElement(): HTMLElement | null {
  // Storage is not available in every browser mode, in which case the banner returns on each visit
  try {
    if (localStorage.getItem(PRELIMINARY_KEY) !== null) return null;
  } catch {
    // Show the banner
  }
  const text = el("span", {}, el("b", {}, "Preliminary results"), " from a model under active development");
  const hide = el("button", { type: "button", title: "Hide", ariaLabel: "Hide" }, "×");
  const element = el("div", { className: "notice preliminary" }, icon(WARNING_ICON), text, hide);
  hide.addEventListener("click", () => {
    element.remove();
    try {
      localStorage.setItem(PRELIMINARY_KEY, "1");
    } catch {
      // Hidden for this visit only
    }
  });
  return element;
}

/** A warning about the shown model, with a link to its latest version that keeps the view and selection. */
function noticeElement(notice: Notice): HTMLElement {
  const element = el("div", { className: "notice" }, notice.text);
  if (notice.link) {
    const { text, query } = notice.link;
    const href = () => `${location.pathname}${query ? `?${query}` : ""}${location.hash}`;
    const link = el("a", { href: href() }, text);
    // The hash has changed since if the view or selection did
    link.addEventListener("click", () => (link.href = href()));
    element.append(" ", link);
  }
  return element;
}

/** A map control next to the scale bar that says when the model was run, from which commit, and with which core. */
function runInfoControl(run: RunInfo): maplibregl.IControl {
  const element = el("div", { className: "maplibregl-ctrl run-info" });
  // Ribasim logs local times with milliseconds, minutes are enough
  const time = (value: string) => value.slice(0, 16).replace("T", " ");
  const parts: (Node | string)[] = [];
  if (run.end) parts.push(`Run finished ${time(run.end)}`);
  else if (run.start) parts.push(`Run started ${time(run.start)}`);
  if (run.commit) {
    const title = run.dirty ? "Run with uncommitted changes to this commit" : "The commit the model was built and run with";
    const link = el("a", { href: `${COMMIT_URL}${run.commit}`, target: "_blank", rel: "noopener", title }, run.commit.slice(0, 7));
    parts.push(parts.length ? " · commit " : "Commit ", link, run.dirty ? " + changes" : "");
  }
  if (run.core) {
    const title = `The Ribasim core the model was run with, built from ${run.core.branch}`;
    const link = el("a", { href: run.core.commit, target: "_blank", rel: "noopener", title }, run.core.version);
    parts.push(parts.length ? " · core " : "Core ", link);
  }
  element.append(...parts);
  return {
    onAdd: () => element,
    onRemove: () => element.remove(),
  };
}

async function main(): Promise<void> {
  const root = document.getElementById("ribasim-viewer");
  if (!root) throw new Error("Missing #ribasim-viewer element");
  root.classList.add("ribasim-viewer");
  const status = el("div", { className: "status" }, "Loading model…");
  const container = el("div", { className: "map" });
  // The warnings stack at the top of the map
  const notices = el("div", { className: "notices" });
  const preliminary = preliminaryElement();
  if (preliminary) notices.append(preliminary);
  root.append(container, status, notices);

  try {
    maplibregl.setWorkerUrl(maplibreWorkerUrl);
    const protocol = new Protocol();
    maplibregl.addProtocol("pmtiles", protocol.tile);
    // The icons and the default base map do not depend on the model, so load them while the model is found
    const icons = loadIconAtlas();
    const defaultStyle = basemapStyle(DEFAULT_BASEMAP);
    // Only awaited when no comparison is shown, so a failure would otherwise go unhandled
    defaultStyle.catch(() => undefined);
    const { manifest, comparison, notice, pinned } = await loadSource();
    // A copied link keeps showing this version of the model, also once it is outdated
    if (pinned !== null) history.replaceState(history.state, "", `?${pinned}${location.hash}`);
    if (notice) notices.append(noticeElement(notice));
    const networkPromise = loadNetwork(manifest, comparison);
    // MapLibre adds its view to the hash, so check for it before creating the map
    const hasView = hashParams().has("map");
    // When comparing models, start with a view of the differences
    const bounds = hasView ? undefined : comparison ? (diffBounds(await networkPromise, comparison.diff) ?? manifest.bounds) : manifest.bounds;
    const map = new maplibregl.Map({
      container,
      hash: "map",
      bounds,
      fitBoundsOptions: { padding: 20 },
      // The network is drawn flat, so rotation and pitch would only disorient
      dragRotate: false,
      pitchWithRotate: false,
      touchPitch: false,
      style: await (initialBasemap(comparison !== null) === DEFAULT_BASEMAP ? defaultStyle : basemapStyle(initialBasemap(comparison !== null))),
      // The default control collapses into an "i" button on narrow maps and once the map is moved
      attributionControl: false,
    });
    map.touchZoomRotate.disableRotation();
    map.keyboard.disableRotation();
    // Zoom with the mouse wheel, pinch or keyboard; the buttons would sit under the panel
    map.addControl(new maplibregl.AttributionControl({ compact: false }), "bottom-right");
    // Controls at the bottom are prepended, so the run info is added first to be right of the scale bar
    if (manifest.run) map.addControl(runInfoControl(manifest.run), "bottom-left");
    map.addControl(new maplibregl.ScaleControl(), "bottom-left");
    // "load" also waits for basemap tiles and a rendered frame; the style is all we need to add layers
    const [network, iconAtlas] = await Promise.all([networkPromise, icons, map.once("style.load")]);
    status.textContent = "Drawing the model…";
    const viewer = new Viewer(map, root, manifest, network, iconAtlas, comparison);
    const selection = selectionFromHash(network);
    if (selection) {
      viewer.select(selection);
      if (!hasView) viewer.zoomTo(selection);
    } else if (!hasView) {
      viewer.zoomToAuthority();
    }
    // A pasted link or going back in history only changes the hash, which selects another feature
    addEventListener("hashchange", ({ oldURL, newURL }) => {
      const next = selectionFromHash(network);
      const view = viewOf(newURL);
      const changed = !sameSelection(next, viewer.selected());
      if (changed) viewer.select(next);
      // Going back also returns to the view of then, which MapLibre reads; a link without a view zooms to its feature
      if (changed && next && (view === null || view === viewOf(oldURL))) viewer.zoomTo(next);
      viewer.syncHash();
    });
    const results = viewer.initResults();
    // Drawing the network and the base map tiles takes a while for large models, so keep saying so
    await map.once("idle");
    status.remove();
    await results;
  } catch (error) {
    root.append(status);
    status.textContent = `Failed to load the model viewer: ${error}`;
    status.classList.add("error");
    throw error;
  }
}

await main();
