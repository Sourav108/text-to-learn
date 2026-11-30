import { useCallback, useEffect, useState } from "react";

export interface AsyncState<T> {
  data: T | null;
  error: unknown;
  loading: boolean;
  reload: () => void;
}

/**
 * Runs `load` when `key` changes (and on `reload`), aborting the previous run. While a reload of
 * the same key runs, the previous data stays visible; for a new key it is hidden at once, so a
 * page never shows the previous course or lesson under a new URL.
 */
export function useAsync<T>(load: (signal: AbortSignal) => Promise<T>, deps: unknown[]): AsyncState<T> {
  const key = JSON.stringify(deps.map((d) => (typeof d === "function" ? "fn" : d)));
  const [nonce, setNonce] = useState(0);
  const [result, setResult] = useState<{ key: string; nonce: number; data: T | null; error: unknown } | null>(null);

  useEffect(() => {
    const ctrl = new AbortController();
    load(ctrl.signal).then(
      (data) => {
        if (!ctrl.signal.aborted) setResult({ key, nonce, data, error: null });
      },
      (error: unknown) => {
        if (!ctrl.signal.aborted) setResult((r) => ({ key, nonce, data: r?.key === key ? r.data : null, error }));
      },
    );
    return () => ctrl.abort();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [key, nonce, ...deps]);

  const reload = useCallback(() => setNonce((n) => n + 1), []);
  const sameKey = result?.key === key;
  return {
    data: sameKey ? result.data : null,
    error: sameKey ? result.error : null,
    loading: !sameKey || result.nonce !== nonce,
    reload,
  };
}
