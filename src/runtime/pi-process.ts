import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";

/** A pid is used again after its process ends; its start time tells the two apart. */
export interface PiProcess {
  pid: number;
  /** Text to compare, not a date. Unset where the system does not tell (Windows). */
  started?: string;
}

/** What the system says of a pid now; undefined when it does not say. */
function look(pid: number): { started: string; zombie: boolean } | undefined {
  try {
    if (process.platform === "linux") {
      // The name in the second field can hold spaces and brackets. Then: state, and 19 further on the start in clock ticks.
      const stat = readFileSync(`/proc/${pid}/stat`, "utf8");
      const fields = stat.slice(stat.lastIndexOf(")") + 2).split(" ");
      return fields[19] ? { started: fields[19], zombie: fields[0] === "Z" } : undefined;
    }
    if (process.platform === "win32") return undefined;
    // In one language and time zone, or two pis could write the same start differently.
    const [state, ...started] = execFileSync("ps", ["-o", "stat=", "-o", "lstart=", "-p", String(pid)], {
      encoding: "utf8", timeout: 2000, stdio: ["ignore", "pipe", "ignore"], env: { ...process.env, LC_ALL: "C", TZ: "UTC" },
    }).trim().split(/\s+/);
    return state && started.length ? { started: started.join(" "), zombie: state.startsWith("Z") } : undefined;
  } catch { return undefined; }
}

let own: PiProcess | undefined;
export function thisProcess(): PiProcess {
  if (!own?.started) own = { pid: process.pid, started: look(process.pid)?.started };
  return own;
}

/** Whether that very process still lives. In doubt it does: its commands must not be stopped. */
export function isAlive({ pid, started }: PiProcess): boolean {
  try { process.kill(pid, 0); }
  catch (error) { if ((error as NodeJS.ErrnoException).code !== "EPERM") return false; }
  const now = look(pid);
  return !now || (!now.zombie && (!started || now.started === started));
}
