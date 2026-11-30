// Response shapes of the API (see the records in api/src/main/java/.../*View.java).

export type JobStatus = "QUEUED" | "OUTLINING" | "GENERATING" | "COMPLETED" | "PARTIAL" | "FAILED" | "CANCELLED";
export type LessonStatus = "PENDING" | "QUEUED" | "SUCCEEDED" | "FAILED";
export type CourseStatus = "GENERATING" | "READY" | "PARTIAL" | "FAILED";

export const TERMINAL_JOB: ReadonlySet<string> = new Set(["COMPLETED", "PARTIAL", "FAILED", "CANCELLED"]);

export interface CourseRequestResult {
  jobId: string;
  courseId: string;
  deduplicated: boolean;
}

export interface CourseSummary {
  id: string;
  currentJobId: string;
  topic: string;
  title: string | null;
  status: CourseStatus;
  totalLessons: number;
  succeededLessons: number;
  failedLessons: number;
  enrolledAt: string;
}

export interface LessonSummary {
  id: string;
  position: number;
  title: string;
  status: LessonStatus;
}

/** A cached YouTube search result for a module (the API holds the key; the browser never does). */
export interface Video {
  videoId: string;
  title: string;
  channelTitle: string;
  thumbnailUrl: string | null;
}

export interface ModuleView {
  id: string;
  position: number;
  title: string;
  objectives: string[];
  videoQuery: string | null;
  /** Empty while the lookup is pending, or when it is off, failed or out of quota. */
  videos: Video[];
  /** A YouTube search for videoQuery, shown when there are no videos. */
  videoSearchUrl: string | null;
  lessons: LessonSummary[];
}

export interface CourseView {
  id: string;
  currentJobId: string;
  topic: string;
  title: string | null;
  description: string | null;
  status: CourseStatus;
  promptVersion: number;
  createdAt: string;
  modules: ModuleView[];
}

export interface JobView {
  id: string;
  kind: string;
  status: JobStatus;
  courseId: string;
  totalLessons: number;
  doneLessons: number;
  failedLessons: number;
  error: string | null;
  createdAt: string;
  startedAt: string | null;
  finishedAt: string | null;
}

export interface SnapshotLesson {
  id: string;
  moduleId: string;
  modulePosition: number;
  position: number;
  title: string;
  status: LessonStatus;
}

export interface JobSnapshot {
  job: JobView;
  lessons: SnapshotLesson[];
}

export interface LessonDelta {
  lessonId: string;
  status: LessonStatus;
  totalLessons: number;
  doneLessons: number;
  failedLessons: number;
}

export type Block =
  | { type: "heading"; level: 2 | 3; text: string }
  | { type: "paragraph"; text: string }
  | { type: "code"; language: string; code: string }
  | { type: "callout"; variant: "info" | "tip" | "warning"; text: string }
  | { type: "list"; ordered: boolean; items: string[] };

export interface Mcq {
  question: string;
  options: string[];
  answerIndex: number;
  explanation: string;
}

export interface LessonContent {
  title: string;
  objectives: string[];
  blocks: Block[];
  mcqs: Mcq[];
}

export interface LessonView {
  id: string;
  courseId: string;
  moduleId: string;
  modulePosition: number;
  position: number;
  title: string;
  status: LessonStatus;
  contentSchemaVersion: number | null;
  content: LessonContent | null;
  generatedBy: { provider: string; model: string } | null;
  updatedAt: string;
}

export type CallOutcome = "OK" | "INVALID_SYNTAX" | "INVALID_SCHEMA" | "INVALID_SEMANTIC" | "RATE_LIMITED" | "ERROR" | "SAFETY";

export interface LlmCall {
  eventId: string;
  seq: number;
  lessonId: string | null;
  purpose: "OUTLINE" | "LESSON" | "REPAIR";
  provider: string;
  model: string;
  outcome: CallOutcome;
  latencyMs: number;
  promptTokens: number;
  completionTokens: number;
  createdAt: string;
}

export interface JobCalls {
  jobId: string;
  calls: LlmCall[];
  servedBy: { lessonId: string; provider: string; model: string }[];
}

/** RFC 9457 problem details, with the API's extensions. */
export interface Problem {
  type?: string;
  title?: string;
  status?: number;
  detail?: string;
  jobId?: string;
  courseId?: string;
  retryAfterSeconds?: number;
}
