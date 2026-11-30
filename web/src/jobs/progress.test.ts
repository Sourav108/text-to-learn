import type { JobSnapshot } from "../api/types";
import { initialProgress, progressReducer, type Progress } from "./progress";

const job = (status: JobSnapshot["job"]["status"], done = 0, failed = 0): JobSnapshot["job"] => ({
  id: "j1", kind: "COURSE", status, courseId: "c1", totalLessons: 2, doneLessons: done, failedLessons: failed,
  error: null, createdAt: "", startedAt: null, finishedAt: null,
});
const lesson = (id: string, status: "QUEUED" | "SUCCEEDED" | "FAILED") => ({
  id, moduleId: "m1", modulePosition: 1, position: id === "a" ? 1 : 2, title: id, status,
});
const snapshot = (s: JobSnapshot): Progress => progressReducer(initialProgress, { type: "snapshot", snapshot: s });

describe("progressReducer", () => {
  it("replaces everything with a snapshot and counts snapshots", () => {
    let p = snapshot({ job: job("OUTLINING"), lessons: [] });
    p = progressReducer(p, { type: "snapshot", snapshot: { job: job("GENERATING"), lessons: [lesson("a", "QUEUED"), lesson("b", "QUEUED")] } });
    expect(p.job?.status).toBe("GENERATING");
    expect(p.lessons.map((l) => l.id)).toEqual(["a", "b"]);
    expect(p.snapshots).toBe(2);
  });

  it("moves a lesson forward with the delta's counters", () => {
    let p = snapshot({ job: job("GENERATING"), lessons: [lesson("a", "QUEUED"), lesson("b", "QUEUED")] });
    p = progressReducer(p, { type: "lesson", delta: { lessonId: "a", status: "SUCCEEDED", totalLessons: 2, doneLessons: 1, failedLessons: 0 } });
    expect(p.lessons[0]?.status).toBe("SUCCEEDED");
    expect(p.job?.doneLessons).toBe(1);
  });

  it("ignores a delta the snapshot already contained and one for an unknown lesson", () => {
    const p = snapshot({ job: job("GENERATING", 1), lessons: [lesson("a", "SUCCEEDED"), lesson("b", "QUEUED")] });
    const stale = progressReducer(p, { type: "lesson", delta: { lessonId: "a", status: "FAILED", totalLessons: 2, doneLessons: 0, failedLessons: 1 } });
    expect(stale).toBe(p);
    const unknown = progressReducer(p, { type: "lesson", delta: { lessonId: "zz", status: "SUCCEEDED", totalLessons: 2, doneLessons: 2, failedLessons: 0 } });
    expect(unknown).toBe(p);
  });

  it("a reconnect's snapshot supersedes deltas from the old connection", () => {
    let p = snapshot({ job: job("GENERATING"), lessons: [lesson("a", "QUEUED"), lesson("b", "QUEUED")] });
    // Missed while disconnected: a succeeded, b failed, job PARTIAL.
    p = progressReducer(p, { type: "snapshot", snapshot: { job: job("PARTIAL", 1, 1), lessons: [lesson("a", "SUCCEEDED"), lesson("b", "FAILED")] } });
    p = progressReducer(p, { type: "finished", status: "PARTIAL" });
    expect(p.lessons.map((l) => l.status)).toEqual(["SUCCEEDED", "FAILED"]);
    expect(p.finishedStatus).toBe("PARTIAL");
    expect(p.job?.failedLessons).toBe(1);
  });
});
