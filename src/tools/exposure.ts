import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";

/** Keep loaded tools (including a selection restored by pi). Old hosts ignore exposure. */
export function enableUpdates(pi: ExtensionAPI, dynamic: boolean) {
  const tools = pi.getAllTools?.() ?? [];
  if (!tools.some(t => t.exposure === "deferred" && t.name === "LoopUpdate")) return;
  const active = pi.getActiveTools(), next = new Set(active);
  const search = tools.some(t => t.name === "tool_search" && t.reachesTools && t.exposure !== "hidden");
  if (search) next.add("tool_search");
  if (dynamic || !search) next.add("LoopUpdate");
  if (next.size !== active.length) pi.setActiveTools([...next]);
}
