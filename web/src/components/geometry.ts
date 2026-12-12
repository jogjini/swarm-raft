export interface Point {
  x: number;
  y: number;
}

/** Quadratic bezier point offset perpendicularly so bidirectional traffic stays separated. */
export function pointOnCurve(a: Point, b: Point, t: number, curveOffset = 14): Point {
  const dx = b.x - a.x;
  const dy = b.y - a.y;
  const len = Math.hypot(dx, dy) || 1;
  const nx = -dy / len;
  const ny = dx / len;
  const mx = (a.x + b.x) / 2 + nx * curveOffset;
  const my = (a.y + b.y) / 2 + ny * curveOffset;
  const inv = 1 - t;
  return {
    x: inv * inv * a.x + 2 * inv * t * mx + t * t * b.x,
    y: inv * inv * a.y + 2 * inv * t * my + t * t * b.y,
  };
}

/** Monotone chain convex hull (CCW in standard coords, CW in SVG y-down coords). */
export function convexHull(points: readonly Point[]): Point[] {
  if (points.length <= 2) return [...points];
  const sorted = [...points].sort((a, b) => (a.x === b.x ? a.y - b.y : a.x - b.x));
  const cross = (o: Point, a: Point, b: Point) =>
    (a.x - o.x) * (b.y - o.y) - (a.y - o.y) * (b.x - o.x);

  const lower: Point[] = [];
  for (const p of sorted) {
    while (
      lower.length >= 2 &&
      cross(lower[lower.length - 2]!, lower[lower.length - 1]!, p) <= 0
    ) {
      lower.pop();
    }
    lower.push(p);
  }
  const upper: Point[] = [];
  for (let i = sorted.length - 1; i >= 0; i--) {
    const p = sorted[i]!;
    while (
      upper.length >= 2 &&
      cross(upper[upper.length - 2]!, upper[upper.length - 1]!, p) <= 0
    ) {
      upper.pop();
    }
    upper.push(p);
  }
  lower.pop();
  upper.pop();
  return lower.concat(upper);
}

/**
 * Rounded convex enclosure around 1, 2, or N points for partition group hulls.
 */
export function expandedHullPath(points: readonly Point[], pad: number): string | null {
  if (points.length === 0) return null;
  if (points.length === 1) {
    const p = points[0]!;
    return `M ${p.x - pad} ${p.y} a ${pad} ${pad} 0 1 0 ${pad * 2} 0 a ${pad} ${pad} 0 1 0 ${-pad * 2} 0`;
  }
  if (points.length === 2) {
    const [a, b] = points as [Point, Point];
    const dx = b.x - a.x;
    const dy = b.y - a.y;
    const len = Math.hypot(dx, dy) || 1;
    // Left-hand normal in SVG y-down coordinates so sweep-flag=1 bows outward.
    const nx = (dy / len) * pad;
    const ny = (-dx / len) * pad;
    return [
      `M ${(a.x + nx).toFixed(1)} ${(a.y + ny).toFixed(1)}`,
      `L ${(b.x + nx).toFixed(1)} ${(b.y + ny).toFixed(1)}`,
      `A ${pad} ${pad} 0 0 1 ${(b.x - nx).toFixed(1)} ${(b.y - ny).toFixed(1)}`,
      `L ${(a.x - nx).toFixed(1)} ${(a.y - ny).toFixed(1)}`,
      `A ${pad} ${pad} 0 0 1 ${(a.x + nx).toFixed(1)} ${(a.y + ny).toFixed(1)}`,
      "Z",
    ].join(" ");
  }

  // For 3+ points, build a smooth rounded polygon by expanding each hull vertex
  // outward from the centroid and joining midpoints with quadratic corner arcs.
  const hull = convexHull(points);
  const cx = hull.reduce((sum, p) => sum + p.x, 0) / hull.length;
  const cy = hull.reduce((sum, p) => sum + p.y, 0) / hull.length;
  const expanded = hull.map((p) => {
    const dx = p.x - cx;
    const dy = p.y - cy;
    const len = Math.hypot(dx, dy) || 1;
    return { x: p.x + (dx / len) * pad, y: p.y + (dy / len) * pad };
  });

  const n = expanded.length;
  const parts: string[] = [];
  for (let i = 0; i < n; i++) {
    const prev = expanded[(i - 1 + n) % n]!;
    const curr = expanded[i]!;
    const next = expanded[(i + 1) % n]!;
    const p1 = { x: curr.x + (prev.x - curr.x) * 0.22, y: curr.y + (prev.y - curr.y) * 0.22 };
    const p2 = { x: curr.x + (next.x - curr.x) * 0.22, y: curr.y + (next.y - curr.y) * 0.22 };
    if (i === 0) {
      parts.push(`M ${p1.x.toFixed(1)} ${p1.y.toFixed(1)}`);
    } else {
      parts.push(`L ${p1.x.toFixed(1)} ${p1.y.toFixed(1)}`);
    }
    parts.push(`Q ${curr.x.toFixed(1)} ${curr.y.toFixed(1)} ${p2.x.toFixed(1)} ${p2.y.toFixed(1)}`);
  }
  parts.push("Z");
  return parts.join(" ");
}
