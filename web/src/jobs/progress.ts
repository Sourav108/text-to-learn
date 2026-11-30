import type { JobSnapshot, JobStatus, JobView, LessonDelta, SnapshotLesson } from "../api/types";

/**
 * A job's progress as the client knows it, built only from the SSE stream: a `snapshot` (or
 * `job.status`, which carries one) replaces everything, lesson deltas move one lesson forward.
 * The server already drops deltas the snapshot contained, but the reducer also never moves a
 * lesson backwards, so a late delta after a reconnect's snapshot is harmless.
 */
export interface Progress {
  job: JobView | null;
  lessons: SnapshotLesson[];
  /** Set by `job.finished`: the stream is over and will not reconnect. */
  finishedStatus: JobStatus | null;
  /** How many snapshots arrived (the first on connect, then one per reconnect or status change). */
  snapshots: number;
}

export const initialProgress: Progress = { job: null, lessons: [], finishedStatus: null, snapshots: 0 };

export type ProgressAction =
  | { type: "snapshot"; snapshot: JobSnapshot }
  | { type: "lesson"; delta: LessonDelta }
  | { type: "finished"; status: JobStatus }
  | { type: "reset" };

const RANK: Record<string, number> = { PENDING: 0, QUEUED: 1, SUCCEEDED: 2, FAILED: 2 };

export function progressReducer(state: Progress, action: ProgressAction): Progress {
  switch (action.type) {
    case "reset":
      return initialProgress;
    case "snapshot":
      return {
        ...state,
        job: action.snapshot.job,
        lessons: action.snapshot.lessons,
        snapshots: state.snapshots + 1,
      };
    case "lesson": {
      const d = action.delta;
      const i = state.lessons.findIndex((l) => l.id === d.lessonId);
      // Unknown lesson: the server sends a fresh snapshot for those, so wait for it.
      if (i < 0) return state;
      const current = state.lessons[i]!;
      if ((RANK[d.status] ?? 0) <= (RANK[current.status] ?? 0)) return state;
      const lessons = state.lessons.slice();
      lessons[i] = { ...current, status: d.status };
      const job = state.job
        ? { ...state.job, totalLessons: d.totalLessons, doneLessons: d.doneLessons, failedLessons: d.failedLessons }
        : null;
      return { ...state, lessons, job };
    }
    case "finished":
      return {
        ...state,
        finishedStatus: action.status,
        job: state.job ? { ...state.job, status: action.status } : null,
      };
  }
}
