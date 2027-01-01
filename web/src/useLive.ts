import { useEffect, useState } from "react";
import { get } from "./data";

export type Live<T> = { data: T | null; error: string | null; at: number | null };

/** Fetches `path` now and every `everyMs` while the page is visible. A failure keeps the last data. */
export function useLive<T>(path: string, everyMs = 60_000): Live<T> {
  const [state, setState] = useState<Live<T> & { path: string }>({ path, data: null, error: null, at: null });
  useEffect(() => {
    const abort = new AbortController();
    const load = async () => {
      if (document.hidden) return;
      try {
        const data = await get<T>(path, AbortSignal.any([abort.signal, AbortSignal.timeout(15_000)]));
        if (!abort.signal.aborted) setState({ path, data, error: null, at: Date.now() });
      } catch (e) {
        if (!abort.signal.aborted)
          setState((s) => ({ ...(s.path === path ? s : { data: null, at: null }), path, error: e instanceof Error ? e.message : String(e) }));
      }
    };
    void load();
    const timer = setInterval(load, everyMs);
    document.addEventListener("visibilitychange", load);
    return () => { abort.abort(); clearInterval(timer); document.removeEventListener("visibilitychange", load); };
  }, [path, everyMs]);
  return state.path === path ? state : { data: null, error: null, at: null };   // never another path's data
}
