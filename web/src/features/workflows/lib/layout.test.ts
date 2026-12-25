import { describe, expect, it } from "vitest";

import {
  NODE_HEIGHT,
  NODE_WIDTH,
  layoutGraph,
  type GraphLayout,
} from "@/features/workflows/lib/layout";
import type { WorkflowGraphNode } from "@/types/api";

/** Build a graph from `{step: dependencies}`, as the API reports it. */
function layout(steps: Record<string, string[]>): GraphLayout {
  const nodes: WorkflowGraphNode[] = Object.entries(steps).map(
    ([name, depends_on]) => ({ name, status: "pending", depends_on }),
  );
  const edges = Object.entries(steps).flatMap(([to, dependencies]) =>
    dependencies.map((from) => ({ from, to })),
  );
  return layoutGraph(nodes, edges);
}

const layersOf = (result: GraphLayout) =>
  Object.fromEntries(result.nodes.map(({ node, layer }) => [node.name, layer]));

function find(result: GraphLayout, name: string) {
  const placed = result.nodes.find(({ node }) => node.name === name);
  if (!placed) throw new Error(`${name} was not placed`);
  return placed;
}

function expectNoOverlap({ nodes }: GraphLayout) {
  nodes.forEach((a, index) => {
    for (const b of nodes.slice(index + 1)) {
      const apart =
        Math.abs(a.x - b.x) >= NODE_WIDTH || Math.abs(a.y - b.y) >= NODE_HEIGHT;
      expect(apart, `${a.node.name} overlaps ${b.node.name}`).toBe(true);
    }
  });
}

describe("layoutGraph", () => {
  it("returns an empty layout without steps", () => {
    expect(layout({})).toEqual({ width: 0, height: 0, nodes: [], edges: [] });
  });

  it("puts a diamond in three columns", () => {
    const result = layout({ a: [], b: ["a"], c: ["a"], d: ["b", "c"] });
    expect(layersOf(result)).toEqual({ a: 0, b: 1, c: 1, d: 2 });
    expect(result.edges).toHaveLength(4);
    expect(find(result, "a").y).toBe(find(result, "d").y);
    expectNoOverlap(result);
  });

  it("stacks a wide fan-out inside the canvas", () => {
    const steps: Record<string, string[]> = { root: [] };
    for (let index = 0; index < 30; index += 1) steps[`s${index}`] = ["root"];
    const result = layout(steps);
    expectNoOverlap(result);
    for (const { x, y } of result.nodes) {
      expect(x).toBeGreaterThanOrEqual(0);
      expect(y).toBeGreaterThanOrEqual(0);
      expect(x + NODE_WIDTH).toBeLessThanOrEqual(result.width);
      expect(y + NODE_HEIGHT).toBeLessThanOrEqual(result.height);
    }
  });

  it("keeps disconnected steps in the first column", () => {
    const result = layout({ a: [], b: ["a"], alone: [] });
    expect(layersOf(result)).toEqual({ a: 0, alone: 0, b: 1 });
    expectNoOverlap(result);
  });

  it("routes an edge that skips a column around the step there", () => {
    const result = layout({ a: [], b: ["a"], c: ["a", "b"] });
    const b = find(result, "b");
    const skip = result.edges.find(({ from, to }) => from === "a" && to === "c");
    // The lane through b's column is the horizontal part of the path.
    const lane = /(\d[\d.]*) H/.exec(skip?.path ?? "");
    const y = Number(lane?.[1]);
    expect(y < b.y || y > b.y + NODE_HEIGHT).toBe(true);
  });

  it("orders children like their parents to avoid crossings", () => {
    const result = layout({ a: [], b: [], under_b: ["b"], under_a: ["a"] });
    expect(find(result, "under_a").y).toBeLessThan(find(result, "under_b").y);
  });

  it("ignores duplicate edges and unknown steps", () => {
    const result = layout({ a: [], b: ["a", "a", "ghost"] });
    expect(result.edges.map(({ from, to }) => [from, to])).toEqual([["a", "b"]]);
  });

  it("still places every step if the data has a cycle", () => {
    const result = layout({ a: [], b: ["a", "c"], c: ["b"] });
    expect(result.nodes).toHaveLength(3);
    expectNoOverlap(result);
  });

  it("accepts step names that are object property names", () => {
    const result = layoutGraph(
      [
        { name: "__proto__", status: "pending" },
        { name: "constructor", status: "pending" },
      ],
      [{ from: "__proto__", to: "constructor" }],
    );
    expect(result.nodes.map(({ layer }) => layer)).toEqual([0, 1]);
  });
});
