import { ApiError, apiFetch, parseRetryAfter } from "./client";

const problem = (status: number, body: object, headers: Record<string, string> = {}) =>
  new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/problem+json", ...headers } });

describe("parseRetryAfter", () => {
  it("reads seconds and HTTP dates", () => {
    expect(parseRetryAfter("120")).toBe(120);
    const now = Date.parse("2026-11-30T12:00:00Z");
    expect(parseRetryAfter("Mon, 30 Nov 2026 12:01:30 GMT", now)).toBe(90);
    expect(parseRetryAfter(null)).toBeNull();
    expect(parseRetryAfter("soon")).toBeNull();
  });
});

describe("apiFetch", () => {
  afterEach(() => vi.unstubAllGlobals());

  it("turns a 429 into an ApiError with Retry-After", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => problem(429, { detail: "Daily limit reached", retryAfterSeconds: 999 }, { "Retry-After": "42" })));
    const err = await apiFetch(async () => "t", "/courses").catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ApiError);
    expect((err as ApiError).status).toBe(429);
    expect((err as ApiError).retryAfterSeconds).toBe(42);
    expect((err as ApiError).message).toBe("Daily limit reached");
  });

  it("keeps the 409's running job and course", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => problem(409, { detail: "busy", jobId: "j1", courseId: "c1" })));
    const err = (await apiFetch(async () => "t", "/courses").catch((e: unknown) => e)) as ApiError;
    expect(err.problem).toMatchObject({ jobId: "j1", courseId: "c1" });
  });

  it("retries a 401 once with a freshly minted token", async () => {
    const fetchMock = vi.fn(async (_url: string, init: RequestInit) =>
      new Headers(init.headers).get("Authorization") === "Bearer fresh" ? new Response("[]", { status: 200 }) : new Response("", { status: 401 }),
    );
    vi.stubGlobal("fetch", fetchMock);
    const getToken = vi.fn(async (opts?: { force?: boolean }) => (opts?.force ? "fresh" : "stale"));
    await expect(apiFetch(getToken, "/courses")).resolves.toEqual([]);
    expect(getToken.mock.calls.map((c) => c[0])).toEqual([{ force: false }, { force: true }]);
    expect(fetchMock.mock.calls[0]?.[0]).toBe("/api/courses");
  });
});
