import { renderHook, waitFor } from "@testing-library/react";
import type { JobSnapshot } from "../api/types";
import { backoffMs, useJobStream } from "./useJobStream";

const job = (status: JobSnapshot["job"]["status"], done: number, failed: number): JobSnapshot["job"] => ({
  id: "j1", kind: "COURSE", status, courseId: "c1", totalLessons: 2, doneLessons: done, failedLessons: failed,
  error: null, createdAt: "", startedAt: null, finishedAt: null,
});
const lesson = (id: string, status: "QUEUED" | "SUCCEEDED" | "FAILED") => ({ id, moduleId: "m", modulePosition: 1, position: 1, title: id, status });

/** An SSE response as the API sends it. */
function sse(events: [string, unknown][]): Response {
  const text = events.map(([name, data], i) => `id:${i + 1}\nevent:${name}\ndata:${JSON.stringify(data)}\n\n`).join("") + ": ping\n\n";
  return new Response(text, { status: 200, headers: { "Content-Type": "text/event-stream" } });
}

describe("useJobStream", () => {
  afterEach(() => vi.unstubAllGlobals());

  it("sends a token on every connect and resyncs from the snapshot after a drop", async () => {
    const responses = [
      // First connection: snapshot, one lesson done, then the server goes away (no job.finished).
      () =>
        sse([
          ["snapshot", { job: job("GENERATING", 0, 0), lessons: [lesson("a", "QUEUED"), lesson("b", "QUEUED")] }],
          ["lesson.completed", { lessonId: "a", status: "SUCCEEDED", totalLessons: 2, doneLessons: 1, failedLessons: 0 }],
          ["server.shutdown", { reason: "SHUTDOWN" }],
        ]),
      // Reconnect: the snapshot already has b's failure that happened in between, then the end.
      () =>
        sse([
          ["snapshot", { job: job("PARTIAL", 1, 1), lessons: [lesson("a", "SUCCEEDED"), lesson("b", "FAILED")] }],
          ["job.finished", { status: "PARTIAL" }],
        ]),
    ];
    const fetchMock = vi.fn(async (_url: RequestInfo | URL, _init?: RequestInit) => responses.shift()!());
    vi.stubGlobal("fetch", fetchMock);
    let n = 0;
    const getToken = vi.fn(async () => `token-${++n}`);

    const { result } = renderHook(() => useJobStream("j1", getToken));

    await waitFor(() => expect(result.current.connection).toBe("finished"), { timeout: 5000 });
    expect(result.current.progress.finishedStatus).toBe("PARTIAL");
    expect(result.current.progress.lessons.map((l) => l.status)).toEqual(["SUCCEEDED", "FAILED"]);
    expect(result.current.progress.job?.failedLessons).toBe(1);
    expect(result.current.reconnects).toBe(1);
    expect(fetchMock).toHaveBeenCalledTimes(2);
    expect(fetchMock.mock.calls[0]?.[0]).toBe("/api/jobs/j1/events");
    const auth = fetchMock.mock.calls.map((c) => new Headers(c[1]?.headers).get("Authorization"));
    expect(auth).toEqual(["Bearer token-1", "Bearer token-2"]);
    expect(result.current.log.map((e) => e.kind)).toContain("shutdown");
  });

  it("reconnects a 401 with a forced new token", async () => {
    const responses = [() => new Response("", { status: 401 }), () => sse([["snapshot", { job: job("COMPLETED", 2, 0), lessons: [] }], ["job.finished", { status: "COMPLETED" }]])];
    vi.stubGlobal("fetch", vi.fn(async () => responses.shift()!()));
    const getToken = vi.fn(async (_opts?: { force?: boolean }) => "t");

    const { result } = renderHook(() => useJobStream("j1", getToken));

    await waitFor(() => expect(result.current.connection).toBe("finished"), { timeout: 5000 });
    expect(getToken.mock.calls.map((c) => c[0])).toEqual([{ force: false }, { force: true }]);
  });

  it("gives up on a 404 instead of reconnecting forever", async () => {
    const fetchMock = vi.fn(async () => new Response("", { status: 404 }));
    vi.stubGlobal("fetch", fetchMock);

    const { result } = renderHook(() => useJobStream("j1", async () => "t"));

    await waitFor(() => expect(result.current.connection).toBe("error"));
    expect(result.current.error).toMatch(/not found/i);
    await new Promise((r) => setTimeout(r, 400));
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });
});

describe("backoffMs", () => {
  it("grows exponentially with full jitter, capped at 15s, at least 250ms", () => {
    expect(backoffMs(1, () => 1)).toBe(1000);
    expect(backoffMs(3, () => 1)).toBe(4000);
    expect(backoffMs(10, () => 1)).toBe(15000);
    expect(backoffMs(3, () => 0)).toBe(250);
  });
});
