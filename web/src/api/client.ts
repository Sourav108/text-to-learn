import { config } from "../config";
import type { CourseRequestResult, CourseSummary, CourseView, JobCalls, LessonView, Problem } from "./types";

/** A non-2xx response, with its problem details and (for 429) how long to wait. */
export class ApiError extends Error {
  readonly status: number;
  readonly problem: Problem;
  readonly retryAfterSeconds: number | null;

  constructor(status: number, problem: Problem, retryAfterSeconds: number | null) {
    super(problem.detail || problem.title || `HTTP ${status}`);
    this.name = "ApiError";
    this.status = status;
    this.problem = problem;
    this.retryAfterSeconds = retryAfterSeconds;
  }
}

/** Retry-After as seconds: delta-seconds or an HTTP date (RFC 9110); null if absent or unreadable. */
export function parseRetryAfter(value: string | null, now: number = Date.now()): number | null {
  if (!value) return null;
  const trimmed = value.trim();
  if (/^\d+$/.test(trimmed)) return Number(trimmed);
  const at = Date.parse(trimmed);
  return Number.isNaN(at) ? null : Math.max(0, Math.ceil((at - now) / 1000));
}

export async function toApiError(res: Response): Promise<ApiError> {
  let problem: Problem = {};
  try {
    const text = await res.text();
    if (text) problem = JSON.parse(text) as Problem;
  } catch {
    problem = {};
  }
  const retryAfter = parseRetryAfter(res.headers.get("Retry-After")) ?? problem.retryAfterSeconds ?? null;
  return new ApiError(res.status, problem, retryAfter);
}

export type GetToken = (opts?: { force?: boolean }) => Promise<string>;

/**
 * One API call with a bearer token. A 401 is retried once with a freshly minted token (the cached
 * one may have expired between check and use); any other error becomes an {@link ApiError}.
 */
export async function apiFetch<T>(
  getToken: GetToken,
  path: string,
  init: RequestInit = {},
  signal?: AbortSignal,
): Promise<T> {
  const send = async (force: boolean) => {
    const token = await getToken({ force });
    const headers = new Headers(init.headers);
    headers.set("Authorization", `Bearer ${token}`);
    headers.set("Accept", "application/json");
    return fetch(`${config.apiBase}${path}`, { ...init, headers, signal });
  };
  let res = await send(false);
  if (res.status === 401) res = await send(true);
  if (!res.ok) throw await toApiError(res);
  return (await res.json()) as T;
}

/** Like {@link apiFetch}, for a binary response (e.g. a PDF). */
export async function apiBlob(getToken: GetToken, path: string, signal?: AbortSignal): Promise<Blob> {
  const send = async (force: boolean) => {
    const token = await getToken({ force });
    return fetch(`${config.apiBase}${path}`, { headers: { Authorization: `Bearer ${token}` }, signal });
  };
  let res = await send(false);
  if (res.status === 401) res = await send(true);
  if (!res.ok) throw await toApiError(res);
  return res.blob();
}

export function api(getToken: GetToken) {
  return {
    listCourses: (signal?: AbortSignal) => apiFetch<CourseSummary[]>(getToken, "/courses", {}, signal),
    getCourse: (id: string, signal?: AbortSignal) => apiFetch<CourseView>(getToken, `/courses/${id}`, {}, signal),
    getLesson: (id: string, signal?: AbortSignal) => apiFetch<LessonView>(getToken, `/lessons/${id}`, {}, signal),
    getLessonPdf: (id: string, signal?: AbortSignal) => apiBlob(getToken, `/lessons/${id}/pdf`, signal),
    getJobCalls: (id: string, signal?: AbortSignal) => apiFetch<JobCalls>(getToken, `/jobs/${id}/calls`, {}, signal),
    /** The key must stay the same when the same request is retried, so the caller supplies it. */
    requestCourse: (topic: string, idempotencyKey: string) =>
      apiFetch<CourseRequestResult>(getToken, "/courses", {
        method: "POST",
        headers: { "Content-Type": "application/json", "Idempotency-Key": idempotencyKey },
        body: JSON.stringify({ topic }),
      }),
  };
}
