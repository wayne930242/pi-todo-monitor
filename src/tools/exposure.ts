import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";

/** Keep loaded tools (including a selection restored by pi). Old hosts ignore exposure. */
export function enableUpdates(pi: ExtensionAPI, dynamic: boolean) {
  const tools = pi.getAllTools?.() ?? [];
  const updates = tools.filter(t => t.exposure === "deferred" && (t.name === "LoopUpdate" || t.name === "MonitorUpdate"));
  if (!updates.length) return;
  const active = pi.getActiveTools(), next = new Set(active);
  if (tools.some(t => t.name === "tool_search" && t.reachesTools && t.exposure !== "hidden")) next.add("tool_search");
  else for (const t of updates) next.add(t.name);
  if (dynamic && updates.some(t => t.name === "LoopUpdate")) next.add("LoopUpdate");
  if (next.size !== active.length) pi.setActiveTools([...next]);
}
