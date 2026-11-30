import type { JobCalls } from "../api/types";
import { analyseCalls } from "../jobs/calls";
import type { JobStream } from "../jobs/useJobStream";
import { StatusBadge } from "./StatusBadge";

/**
 * What the backend did for this job: its state and counters from the SSE stream, the stream's own
 * connection state, and from the job's LLM calls which provider served each lesson, with retries,
 * repairs, failovers and redeliveries. Calls are reported with a lesson's result, so a retry in
 * progress appears only when that lesson finishes.
 */
export function EngPanel({
  stream,
  calls,
  callsError,
  titles,
}: {
  stream: JobStream;
  calls: JobCalls | null;
  callsError: unknown;
  titles: Map<string, string>;
}) {
  const job = stream.progress.job;
  const { tasks, events } = analyseCalls(calls?.calls ?? []);
  const served = new Map((calls?.servedBy ?? []).map((s) => [s.lessonId, s]));
  const title = (id: string | null) => (id === null ? "Outline" : (titles.get(id) ?? id.slice(0, 8)));
  const rows = [...tasks.values()].sort((a, b) => (a.lessonId === null ? -1 : b.lessonId === null ? 1 : 0));
  const totals = rows.reduce(
    (t, r) => ({
      calls: t.calls + r.calls,
      failed: t.failed + r.failedCalls,
      failovers: t.failovers + (r.failedOver ? 1 : 0),
      switches: t.switches + (r.switchedModel ? 1 : 0),
    }),
    { calls: 0, failed: 0, failovers: 0, switches: 0 },
  );

  return (
    <aside className="eng">
      <h3>Engineering</h3>
      <dl>
        <dt>Job</dt>
        <dd>{job ? <StatusBadge status={job.status} /> : "—"}</dd>
        <dt>Lessons</dt>
        <dd>{job ? `${job.doneLessons} ok, ${job.failedLessons} failed, ${job.totalLessons} total` : "—"}</dd>
        <dt>Stream</dt>
        <dd>
          <span className={`dot dot-${stream.connection}`} /> {stream.connection}
          {stream.reconnects > 0 && `, ${stream.reconnects} reconnect${stream.reconnects > 1 ? "s" : ""}`}
          {`, ${stream.progress.snapshots} snapshot${stream.progress.snapshots === 1 ? "" : "s"}`}
        </dd>
        {job?.error && (
          <>
            <dt>Error</dt>
            <dd>{job.error}</dd>
          </>
        )}
        <dt>LLM calls</dt>
        <dd>
          {calls
            ? `${totals.calls} calls, ${totals.failed} not OK; tasks failed over: ${totals.failovers}, switched model: ${totals.switches}`
            : "—"}
        </dd>
      </dl>
      {stream.error && <p className="error small">Stream: {stream.error}</p>}
      {callsError ? <p className="error small">Could not load LLM calls.</p> : null}

      {rows.length > 0 && (
        <table>
          <thead>
            <tr>
              <th>Task</th>
              <th>Served by</th>
              <th title="LLM calls (not OK)">Calls</th>
              <th title="Result events: more than 1 means it was delivered again">Deliv.</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((r) => {
              const s = r.lessonId ? served.get(r.lessonId) : undefined;
              return (
                <tr key={r.lessonId ?? "outline"}>
                  <td>{title(r.lessonId)}</td>
                  <td>
                    {s ? `${s.provider}/${s.model}` : r.providers.join(" → ")}
                    {r.failedOver && <span className="tag">failover</span>}
                    {r.switchedModel && <span className="tag">model switch</span>}
                  </td>
                  <td>
                    {r.calls}
                    {r.failedCalls > 0 && ` (${r.failedCalls})`}
                  </td>
                  <td>{r.deliveries}</td>
                </tr>
              );
            })}
          </tbody>
        </table>
      )}

      {events.length > 0 && (
        <>
          <h4>Retries and failover</h4>
          <ul className="log">
            {events.map((e, i) => (
              <li key={i} className={`ev-${e.kind}`}>
                <time>{new Date(e.at).toLocaleTimeString()}</time> {title(e.lessonId)}: {e.text}
              </li>
            ))}
          </ul>
        </>
      )}

      <h4>Stream events</h4>
      <ul className="log">
        {stream.log.map((e, i) => (
          <li key={i} className={`ev-${e.kind}`}>
            <time>{e.at.toLocaleTimeString()}</time> {e.text}
          </li>
        ))}
      </ul>
    </aside>
  );
}
