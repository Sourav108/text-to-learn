import { useEffect, useRef, useState, type FormEvent } from "react";
import { Link, useNavigate } from "react-router";
import { ApiError, api } from "../api/client";
import { useAuth } from "../auth/auth";
import { ErrorBox } from "./ErrorBox";

const MAX_TOPIC = 200;

type Outcome =
  | { kind: "idle" }
  | { kind: "conflict"; courseId?: string; message: string }
  | { kind: "limited"; until: number; message: string }
  | { kind: "error"; error: unknown };

/**
 * The prompt form. One Idempotency-Key per topic: retrying the same topic after a network error
 * reuses it (the API replays its stored answer instead of starting a second generation); editing
 * the topic makes a new one (the same key with a different body would be a 422).
 */
export function PromptForm() {
  const { getToken } = useAuth();
  const navigate = useNavigate();
  const [topic, setTopic] = useState("");
  const [busy, setBusy] = useState(false);
  const [outcome, setOutcome] = useState<Outcome>({ kind: "idle" });
  const key = useRef<{ topic: string; key: string } | null>(null);
  const now = useNow(outcome.kind === "limited");

  const waitSeconds = outcome.kind === "limited" ? Math.max(0, Math.ceil((outcome.until - now) / 1000)) : 0;

  async function submit(e: FormEvent) {
    e.preventDefault();
    const t = topic.trim();
    if (!t || busy || waitSeconds > 0) return;
    if (key.current?.topic !== t) key.current = { topic: t, key: crypto.randomUUID() };
    setBusy(true);
    setOutcome({ kind: "idle" });
    try {
      const res = await api(getToken).requestCourse(t, key.current.key);
      navigate(`/courses/${res.courseId}`, { state: { deduplicated: res.deduplicated } });
    } catch (err) {
      if (err instanceof ApiError && err.status === 409) {
        setOutcome({ kind: "conflict", courseId: err.problem.courseId, message: err.message });
      } else if (err instanceof ApiError && err.status === 429) {
        const secs = err.retryAfterSeconds ?? 60;
        setOutcome({ kind: "limited", until: Date.now() + secs * 1000, message: err.message });
      } else {
        setOutcome({ kind: "error", error: err });
      }
      // A refused request did nothing: the next try may use a new key.
      if (err instanceof ApiError) key.current = null;
    } finally {
      setBusy(false);
    }
  }

  return (
    <form className="prompt" onSubmit={submit}>
      <label htmlFor="topic">What do you want to learn?</label>
      <div className="row">
        <input
          id="topic"
          value={topic}
          maxLength={MAX_TOPIC}
          placeholder="e.g. Kafka consumer groups"
          onChange={(e) => setTopic(e.target.value)}
          disabled={busy}
        />
        <button type="submit" disabled={busy || !topic.trim() || waitSeconds > 0}>
          {busy ? "Requesting…" : waitSeconds > 0 ? `Wait ${formatWait(waitSeconds)}` : "Generate course"}
        </button>
      </div>
      <p className="muted small">
        {topic.length}/{MAX_TOPIC}. A topic someone already generated is shared, not generated again.
      </p>
      {outcome.kind === "conflict" && (
        <div className="warn" role="alert">
          You already have a course generating; one at a time.{" "}
          {outcome.courseId && <Link to={`/courses/${outcome.courseId}`}>Follow it</Link>}
          <div className="muted small">{outcome.message}</div>
        </div>
      )}
      {outcome.kind === "limited" && (
        <div className="warn" role="alert">
          {waitSeconds > 0 ? `Rate limited: try again in ${formatWait(waitSeconds)}.` : "You can try again now."}
          <div className="muted small">{outcome.message}</div>
        </div>
      )}
      {outcome.kind === "error" && <ErrorBox error={outcome.error} />}
    </form>
  );
}

export function formatWait(seconds: number): string {
  if (seconds < 60) return `${seconds}s`;
  const h = Math.floor(seconds / 3600);
  const m = Math.floor((seconds % 3600) / 60);
  const s = seconds % 60;
  return h > 0 ? `${h}h ${m}m` : `${m}m ${s}s`;
}

/** The current time, ticking every second while `active`. */
function useNow(active: boolean): number {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    if (!active) return;
    const tick = () => setNow(Date.now());
    const first = setTimeout(tick, 0);
    const id = setInterval(tick, 1000);
    return () => {
      clearTimeout(first);
      clearInterval(id);
    };
  }, [active]);
  return now;
}
