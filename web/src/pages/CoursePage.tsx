import { useEffect, useMemo, useState } from "react";
import { Link, useLocation, useParams } from "react-router";
import { ApiError, api } from "../api/client";
import { TERMINAL_JOB, type JobCalls, type LessonStatus } from "../api/types";
import { useAuth } from "../auth/auth";
import { EngPanel } from "../components/EngPanel";
import { ModuleVideos } from "../components/ModuleVideos";
import { ErrorBox, Loading } from "../components/ErrorBox";
import { StatusBadge } from "../components/StatusBadge";
import { useAsync } from "../components/useAsync";
import { useJobStream } from "../jobs/useJobStream";

export function CoursePage() {
  const { courseId = "" } = useParams();
  const location = useLocation();
  const deduplicated = (location.state as { deduplicated?: boolean } | null)?.deduplicated;
  const { getToken } = useAuth();
  const course = useAsync((signal) => api(getToken).getCourse(courseId, signal), [courseId, getToken]);
  const jobId = course.data?.currentJobId ?? null;
  const stream = useJobStream(jobId, getToken);
  const { progress } = stream;

  // The stream knows lesson statuses before the course structure is re-read.
  const live = useMemo(() => new Map(progress.lessons.map((l) => [l.id, l.status])), [progress.lessons]);
  const courseLessons = course.data?.modules.reduce((n, m) => n + m.lessons.length, 0) ?? 0;

  // Re-read the structure when the outline appears (lessons the course view does not have yet)
  // and when the job finishes (course status READY / PARTIAL / FAILED).
  const reloadCourse = course.reload;
  const outlineArrived = progress.lessons.length > courseLessons;
  const finished = progress.finishedStatus !== null && course.data?.status === "GENERATING";
  useEffect(() => {
    if (outlineArrived || finished) reloadCourse();
  }, [outlineArrived, finished, reloadCourse]);

  const calls = useJobCalls(jobId, (progress.job?.doneLessons ?? 0) + (progress.job?.failedLessons ?? 0), progress.finishedStatus);

  const titles = useMemo(() => {
    const m = new Map<string, string>();
    course.data?.modules.forEach((mod) => mod.lessons.forEach((l) => m.set(l.id, l.title)));
    progress.lessons.forEach((l) => m.set(l.id, l.title));
    return m;
  }, [course.data, progress.lessons]);

  if (course.error && !course.data) {
    return (
      <div>
        <ErrorBox error={course.error} onRetry={course.reload} />
        <Link to="/">← All courses</Link>
      </div>
    );
  }
  if (!course.data) return <Loading what="the course" />;

  const c = course.data;
  const job = progress.job;
  const jobStatus = job?.status;
  const running = jobStatus !== undefined && !TERMINAL_JOB.has(jobStatus);
  const failedCount = progress.lessons.filter((l) => l.status === "FAILED").length;

  return (
    <div className="course-layout">
      <div>
        <Link to="/">← All courses</Link>
        <h1>{c.title ?? c.topic}</h1>
        <p className="muted">
          <StatusBadge status={c.status} /> Topic: “{c.topic}”
        </p>
        {deduplicated && <p className="info">Someone already asked for this topic, so you joined their course: no new generation.</p>}
        {c.description && <p>{c.description}</p>}

        {job && running && (
          <div className="progress" aria-live="polite">
            <div className="bar">
              <div style={{ width: `${job.totalLessons ? ((job.doneLessons + job.failedLessons) / job.totalLessons) * 100 : 3}%` }} />
            </div>
            {jobStatus === "QUEUED" && "Queued…"}
            {jobStatus === "OUTLINING" && "Writing the outline…"}
            {jobStatus === "GENERATING" && `Generating lessons: ${job.doneLessons + job.failedLessons} of ${job.totalLessons} done`}
          </div>
        )}
        {stream.connection === "reconnecting" && <p className="warn small">Connection lost, reconnecting… (progress resumes from a fresh snapshot)</p>}
        {stream.error && <ErrorBox error={new Error(`Live progress unavailable: ${stream.error}`)} />}

        {c.status === "PARTIAL" && (
          <div className="warn">
            {failedCount || job?.failedLessons} lesson(s) failed after every retry and failover; the rest are ready. Regenerating a lesson is
            not available yet.
          </div>
        )}
        {c.status === "FAILED" && <RetryCourse topic={c.topic} error={job?.error ?? null} onStarted={course.reload} />}
        {jobStatus === "CANCELLED" && <div className="warn">This generation was cancelled.</div>}

        {c.modules.length === 0 && running && <p className="muted">Lessons appear here once the outline is ready.</p>}
        {c.modules.map((m) => (
          <section key={m.id} className="module">
            <h2>
              {m.position}. {m.title}
            </h2>
            {m.objectives.length > 0 && <p className="muted small">{m.objectives.join(" · ")}</p>}
            <ol>
              {m.lessons.map((l) => {
                const status: LessonStatus = live.get(l.id) ?? l.status;
                return (
                  <li key={l.id} className={`lesson lesson-${status.toLowerCase()}`}>
                    {status === "SUCCEEDED" ? <Link to={`/courses/${c.id}/lessons/${l.id}`}>{l.title}</Link> : <span>{l.title}</span>}{" "}
                    {status !== "SUCCEEDED" && <StatusBadge status={status === "QUEUED" && running ? "generating" : status} />}
                  </li>
                );
              })}
            </ol>
            <ModuleVideos module={m} />
          </section>
        ))}
      </div>
      <EngPanel stream={stream} calls={calls.data} callsError={calls.error} titles={titles} />
    </div>
  );
}

/** The job's LLM calls, re-read (debounced) whenever another lesson finishes. */
function useJobCalls(jobId: string | null, finishedLessons: number, finishedStatus: string | null) {
  const { getToken } = useAuth();
  const [data, setData] = useState<JobCalls | null>(null);
  const [error, setError] = useState<unknown>(null);
  useEffect(() => {
    if (!jobId) return;
    const ctrl = new AbortController();
    const t = setTimeout(() => {
      api(getToken)
        .getJobCalls(jobId, ctrl.signal)
        .then((d) => {
          setData(d);
          setError(null);
        })
        .catch((e: unknown) => {
          if (!ctrl.signal.aborted) setError(e);
        });
    }, 400);
    return () => {
      clearTimeout(t);
      ctrl.abort();
    };
  }, [jobId, finishedLessons, finishedStatus, getToken]);
  return { data, error };
}

/** A FAILED course is retried by requesting its topic again (the API restarts it). */
function RetryCourse({ topic, error, onStarted }: { topic: string; error: string | null; onStarted: () => void }) {
  const { getToken } = useAuth();
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState<unknown>(null);
  const [key] = useState(() => crypto.randomUUID());
  return (
    <div className="warn">
      Generation failed{error ? `: ${error}` : ""}.{" "}
      <button
        type="button"
        disabled={busy}
        onClick={async () => {
          setBusy(true);
          setFailure(null);
          try {
            await api(getToken).requestCourse(topic, key);
            onStarted();
          } catch (e) {
            setFailure(e);
          } finally {
            setBusy(false);
          }
        }}
      >
        {busy ? "Retrying…" : "Retry generation"}
      </button>
      {failure ? (
        <ErrorBox
          error={
            failure instanceof ApiError && failure.status === 429 && failure.retryAfterSeconds
              ? new Error(`${failure.message} (try again in ${failure.retryAfterSeconds}s)`)
              : failure
          }
        />
      ) : null}
    </div>
  );
}
