export type JsonShape = "array" | "object";

export interface JsonParseResult {
  value?: unknown;
  error?: string;
}

function shapeHint(shape: JsonShape): string {
  return shape === "array"
    ? 'a JSON array, for example ["report.csv", 3]'
    : 'a JSON object, for example {"region": "eu"}';
}

/**
 * Parse the args/kwargs editors. An empty field means "none" and maps to an
 * empty array or object; anything else must be valid JSON of the right shape.
 */
export function parseJsonField(text: string, shape: JsonShape): JsonParseResult {
  const trimmed = text.trim();
  if (!trimmed) {
    return { value: shape === "array" ? [] : {} };
  }

  let parsed: unknown;
  try {
    parsed = JSON.parse(trimmed);
  } catch (error) {
    const message = error instanceof Error ? error.message : "unexpected token";
    return { error: `Invalid JSON: ${message}` };
  }

  if (shape === "array") {
    if (!Array.isArray(parsed)) {
      return { error: `Expected ${shapeHint(shape)}.` };
    }
    return { value: parsed };
  }

  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
    return { error: `Expected ${shapeHint(shape)}.` };
  }
  return { value: parsed as Record<string, unknown> };
}

/** Pretty-print valid JSON; invalid text is returned unchanged. */
export function formatJson(text: string): string {
  try {
    return JSON.stringify(JSON.parse(text), null, 2);
  } catch {
    return text;
  }
}
