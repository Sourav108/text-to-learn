import { fetchEventSource, type EventSourceMessage } from "@microsoft/fetch-event-source";
import { useEffect, useReducer, useRef } from "react";
import type { GetToken } from "../api/client";
import type { JobSnapshot, JobStatus, LessonDelta } from "../api/types";
import { config } from "../config";
import { initialProgress, progressReducer, type Progress, type ProgressAction } from "./progress";

export type ConnectionState = "connecting" | "open" | "reconnecting" | "finished" | "error";

export interface StreamLogEntry {
  at: Date;
  kind: "connect" | "snapshot" | "job.status" | "lesson" | "finished" | "shutdown" | "retry" | "error";
  text: string;
}

export interface JobStream {
  progress: Progress;
  connection: ConnectionState;
  /** Successful (re)connections after the first. */
  reconnects: number;
  /** Fatal error (job not found, not visible): no more reconnects. */
  error: string | null;
  log: StreamLogEntry[];
}

const MAX_LOG = 60;

interface StreamState extends Omit<JobStream, "progress"> {
  jobId: string | null;
  progress: Progress;
}

type StreamAction =
  | { type: "progress"; action: ProgressAction }
  | { type: "connection"; connection: ConnectionState }
  | { type: "reconnected" }
  | { type: "fatal"; error: string }
  | { type: "log"; entry: StreamLogEntry };

const initialStream = (jobId: string | null): StreamState => ({
  jobId,
  progress: initialProgress,
  connection: "connecting",
  reconnects: 0,
  error: null,
  log: [],
});

/** Every action carries the job it is for; one for another job starts that job's state afresh. */
function streamReducer(state: StreamState, [jobId, a]: [string, StreamAction]): StreamState {
  const s = state.jobId === jobId ? state : initialStream(jobId);
  switch (a.type) {
    case "progress":
      return { ...s, progress: progressReducer(s.progress, a.action) };
    case "connection":
      return { ...s, connection: a.connection };
    case "reconnected":
      return { ...s, reconnects: s.reconnects + 1 };
    case "fatal":
      return { ...s, connection: "error", error: a.error };
    case "log":
      return { ...s, log: [a.entry, ...s.log].slice(0, MAX_LOG) };
  }
}

/** Stop reconnecting. */
class FatalError extends Error {}
/** Reconnect after a backoff. */
class RetriableError extends Error {}

/** Exponential backoff with full jitter: up to 1s, 2s, 4s ... capped at 15s. */
export function backoffMs(failures: number, random: () => number = Math.random): number {
  const cap = Math.min(15_000, 1000 * 2 ** Math.max(0, failures - 1));
  return Math.max(250, Math.round(random() * cap));
}

/**
 * Follows `GET /jobs/{id}/events`.
 *
 * Native EventSource cannot send `Authorization`, so this uses fetch-event-source with a `fetch`
 * that asks for a token on every (re)connect: a stream that reconnects 20 minutes later sends a
 * current token, not the one it started with. A 401 reconnects with a freshly minted token.
 *
 * Reconnects never replay: the server's first event on every connection is a full `snapshot`, so
 * the client simply replaces its state. Only `job.finished` ends the stream for good; a close
 * without it (server shutdown, the 30-minute server timeout, a dropped network, the tab going to
 * the background) reconnects with backoff.
 */
export function useJobStream(jobId: string | null, getToken: GetToken): JobStream {
  const [state, send] = useReducer(streamReducer, jobId, initialStream);
  // The latest getToken, read at each connect: a new function identity (e.g. after the auth
  // provider re-renders) must not tear down and reopen the stream.
  const tokenRef = useRef(getToken);
  useEffect(() => {
    tokenRef.current = getToken;
  }, [getToken]);

  useEffect(() => {
    if (!jobId) return;
    const ctrl = new AbortController();
    const act = (a: StreamAction) => send([jobId, a]);
    const dispatch = (action: ProgressAction) => act({ type: "progress", action });
    const setConnection = (connection: ConnectionState) => act({ type: "connection", connection });
    const add = (kind: StreamLogEntry["kind"], text: string) => act({ type: "log", entry: { at: new Date(), kind, text } });

    let finished = false;
    let failures = 0;
    let opens = 0;
    let forceToken = false;

    const authedFetch: typeof fetch = async (input, init) => {
      const token = await tokenRef.current({ force: forceToken });
      forceToken = false;
      const headers = new Headers(init?.headers);
      headers.set("Authorization", `Bearer ${token}`);
      return fetch(input, { ...init, headers });
    };

    const onMessage = (msg: EventSourceMessage) => {
      switch (msg.event) {
        case "snapshot":
        case "job.status": {
          const snapshot = JSON.parse(msg.data) as JobSnapshot;
          dispatch({ type: "snapshot", snapshot });
          add(
            msg.event === "snapshot" ? "snapshot" : "job.status",
            `${msg.event}: ${snapshot.job.status}, ${snapshot.job.doneLessons}+${snapshot.job.failedLessons}/${snapshot.job.totalLessons} lessons`,
          );
          break;
        }
        case "lesson.completed":
        case "lesson.failed": {
          const delta = JSON.parse(msg.data) as LessonDelta;
          dispatch({ type: "lesson", delta });
          add("lesson", `${msg.event} ${delta.lessonId.slice(0, 8)} (${delta.doneLessons}+${delta.failedLessons}/${delta.totalLessons})`);
          break;
        }
        case "job.finished": {
          const { status } = JSON.parse(msg.data) as { status: JobStatus };
          finished = true;
          dispatch({ type: "finished", status });
          setConnection("finished");
          add("finished", `job.finished: ${status}`);
          break;
        }
        case "server.shutdown":
          add("shutdown", "server.shutdown: the API instance is going away; will reconnect");
          break;
        default:
          // Unknown events are ignored, so the server can add some without breaking old clients.
          break;
      }
    };

    fetchEventSource(`${config.apiBase}/jobs/${jobId}/events`, {
      signal: ctrl.signal,
      fetch: authedFetch,
      headers: { Accept: "text/event-stream" },
      async onopen(res) {
        const type = res.headers.get("content-type") ?? "";
        if (res.ok && type.startsWith("text/event-stream")) {
          failures = 0;
          opens += 1;
          if (opens > 1) act({ type: "reconnected" });
          setConnection("open");
          add("connect", opens > 1 ? "reconnected" : "connected");
          return;
        }
        if (res.status === 401) {
          forceToken = true;
          throw new RetriableError("401: retrying with a new token");
        }
        if (res.status >= 400 && res.status < 500 && res.status !== 429) {
          throw new FatalError(res.status === 404 ? "Job not found (or not visible to you)" : `HTTP ${res.status}`);
        }
        throw new RetriableError(`HTTP ${res.status}`);
      },
      onmessage: onMessage,
      onclose() {
        if (!finished) throw new RetriableError("stream closed before job.finished");
      },
      onerror(err: unknown) {
        if (err instanceof FatalError) throw err;
        failures += 1;
        const wait = backoffMs(failures);
        setConnection("reconnecting");
        add("retry", `${err instanceof Error ? err.message : "network error"}; reconnecting in ${(wait / 1000).toFixed(1)}s`);
        return wait;
      },
    }).catch((err: unknown) => {
      if (ctrl.signal.aborted) return;
      const message = err instanceof Error ? err.message : String(err);
      act({ type: "fatal", error: message });
      add("error", message);
    });

    return () => ctrl.abort();
  }, [jobId]);

  // Until the first event for a new job arrives, the state still belongs to the previous one.
  const current = state.jobId === jobId ? state : initialStream(jobId);
  return { progress: current.progress, connection: current.connection, reconnects: current.reconnects, error: current.error, log: current.log };
}
