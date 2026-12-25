import type { WorkflowGraphEdge, WorkflowGraphNode } from "@/types/api";

export const NODE_WIDTH = 208;
export const NODE_HEIGHT = 72;
const COLUMN_GAP = 56;
const ROW_GAP = 20;
/** Height reserved where a long edge passes through a column. */
const LANE_HEIGHT = 12;
const PADDING = 16;

export interface PlacedNode {
  node: WorkflowGraphNode;
  /** Position in the API's node list, used to pair it with the step list. */
  index: number;
  layer: number;
  x: number;
  y: number;
}

export interface PlacedEdge {
  from: string;
  to: string;
  /** SVG path data. */
  path: string;
}

export interface GraphLayout {
  width: number;
  height: number;
  /** Column by column, top to bottom: also the keyboard order. */
  nodes: PlacedNode[];
  edges: PlacedEdge[];
}

/** A slot in a column: a step, or the lane a long edge takes through it. */
interface Slot {
  step?: { node: WorkflowGraphNode; index: number };
  parents: Slot[];
  order: number;
  x: number;
  y: number;
}

/** Edges between known, different steps, without duplicates. */
function cleanEdges(
  nodes: WorkflowGraphNode[],
  edges: WorkflowGraphEdge[],
): WorkflowGraphEdge[] {
  const names = new Set(nodes.map((node) => node.name));
  const targets = new Map<string, Set<string>>();
  return edges.filter(({ from, to }) => {
    if (from === to || !names.has(from) || !names.has(to)) return false;
    const seen = targets.get(from) ?? new Set<string>();
    targets.set(from, seen);
    if (seen.has(to)) return false;
    seen.add(to);
    return true;
  });
}

/**
 * Column per step: one past its deepest dependency. The backend rejects
 * cycles; if one arrives anyway its steps stay in the columns reached so far.
 */
function assignLayers(
  nodes: WorkflowGraphNode[],
  edges: WorkflowGraphEdge[],
): Map<string, number> {
  const layers = new Map(nodes.map((node) => [node.name, 0]));
  const waiting = new Map(nodes.map((node) => [node.name, 0]));
  const children = new Map<string, string[]>();
  for (const { from, to } of edges) {
    waiting.set(to, (waiting.get(to) ?? 0) + 1);
    children.set(from, [...(children.get(from) ?? []), to]);
  }

  const ready = nodes
    .map((node) => node.name)
    .filter((name) => waiting.get(name) === 0);
  for (let next = 0; next < ready.length; next += 1) {
    const name = ready[next];
    for (const child of children.get(name) ?? []) {
      layers.set(
        child,
        Math.max(layers.get(child) ?? 0, (layers.get(name) ?? 0) + 1),
      );
      const left = (waiting.get(child) ?? 0) - 1;
      waiting.set(child, left);
      if (left === 0) ready.push(child);
    }
  }
  return layers;
}

function meanParentOrder(slot: Slot): number {
  if (slot.parents.length === 0) return slot.order;
  const total = slot.parents.reduce((sum, parent) => sum + parent.order, 0);
  return total / slot.parents.length;
}

const slotHeight = (slot: Slot) => (slot.step ? NODE_HEIGHT : LANE_HEIGHT);
const columnX = (layer: number) =>
  PADDING + layer * (NODE_WIDTH + COLUMN_GAP);

/**
 * Left-to-right layered layout. An edge that skips columns gets its own lane
 * in each of them, so it is never hidden behind an unrelated step.
 */
export function layoutGraph(
  nodes: WorkflowGraphNode[],
  rawEdges: WorkflowGraphEdge[],
): GraphLayout {
  if (nodes.length === 0) return { width: 0, height: 0, nodes: [], edges: [] };

  const edges = cleanEdges(nodes, rawEdges);
  const layers = assignLayers(nodes, edges);
  const columns: Slot[][] = Array.from(
    { length: Math.max(...layers.values()) + 1 },
    () => [],
  );
  const addSlot = (layer: number, step?: Slot["step"]): Slot => {
    const column = columns[layer];
    const slot: Slot = { step, parents: [], order: column.length, x: 0, y: 0 };
    column.push(slot);
    return slot;
  };

  const slots = new Map<string, Slot>();
  nodes.forEach((node, index) => {
    slots.set(node.name, addSlot(layers.get(node.name) ?? 0, { node, index }));
  });

  // Long edges leaving the same step share a lane, which bounds their number.
  const lanes = new Map<string, Slot[]>();
  const routes: Array<{ from: string; to: string; slots: Slot[] }> = [];
  for (const { from, to } of edges) {
    const start = slots.get(from);
    const end = slots.get(to);
    if (!start || !end) continue;
    const firstLayer = (layers.get(from) ?? 0) + 1;
    const laneCount = Math.max(0, (layers.get(to) ?? 0) - firstLayer);
    const lane = lanes.get(from) ?? [];
    lanes.set(from, lane);
    while (lane.length < laneCount) {
      const slot = addSlot(firstLayer + lane.length);
      slot.parents.push(lane[lane.length - 1] ?? start);
      lane.push(slot);
    }
    const through = lane.slice(0, laneCount);
    end.parents.push(through[through.length - 1] ?? start);
    routes.push({ from, to, slots: [start, ...through, end] });
  }

  // Follow the parents' order to limit crossings, then centre each column.
  const heights = columns.map((column, layer) => {
    if (layer > 0) {
      const ranked = column.map((slot) => ({
        slot,
        rank: meanParentOrder(slot),
      }));
      ranked.sort((a, b) => a.rank - b.rank || a.slot.order - b.slot.order);
      ranked.forEach(({ slot }, order) => {
        slot.order = order;
        column[order] = slot;
      });
    }
    return column.reduce(
      (total, slot) => total + slotHeight(slot),
      ROW_GAP * (column.length - 1),
    );
  });
  const contentHeight = Math.max(...heights);
  columns.forEach((column, layer) => {
    let y = PADDING + (contentHeight - heights[layer]) / 2;
    for (const slot of column) {
      slot.x = columnX(layer);
      slot.y = y;
      y += slotHeight(slot) + ROW_GAP;
    }
  });

  return {
    width: columnX(columns.length) - COLUMN_GAP + PADDING,
    height: contentHeight + PADDING * 2,
    nodes: columns.flatMap((column, layer) =>
      column.flatMap((slot) =>
        slot.step ? [{ ...slot.step, layer, x: slot.x, y: slot.y }] : [],
      ),
    ),
    edges: routes.map(({ from, to, slots: route }) => ({
      from,
      to,
      path: edgePath(route),
    })),
  };
}

/** Curve between columns, straight through the lanes in between. */
function edgePath(route: Slot[]): string {
  const middle = (slot: Slot) => slot.y + slotHeight(slot) / 2;
  let path = `M ${route[0].x + NODE_WIDTH} ${middle(route[0])}`;
  for (let index = 1; index < route.length; index += 1) {
    const previous = route[index - 1];
    const slot = route[index];
    const bend = slot.x - COLUMN_GAP / 2;
    path += ` C ${bend} ${middle(previous)} ${bend} ${middle(slot)} ${slot.x} ${middle(slot)}`;
    if (!slot.step) path += ` H ${slot.x + NODE_WIDTH}`;
  }
  return path;
}
