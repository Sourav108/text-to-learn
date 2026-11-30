import { Link } from "react-router";
import { api } from "../api/client";
import { useAuth } from "../auth/auth";
import { ErrorBox, Loading } from "./ErrorBox";
import { StatusBadge } from "./StatusBadge";
import { useAsync } from "./useAsync";

export function CourseList() {
  const { getToken } = useAuth();
  const { data, error, loading, reload } = useAsync((signal) => api(getToken).listCourses(signal), [getToken]);

  return (
    <section>
      <div className="row spread">
        <h2>Your courses</h2>
        <button type="button" className="link" onClick={reload} disabled={loading}>
          Refresh
        </button>
      </div>
      {error ? (
        <ErrorBox error={error} onRetry={reload} />
      ) : !data ? (
        <Loading what="your courses" />
      ) : data.length === 0 ? (
        <p className="muted">No courses yet. Ask for one above.</p>
      ) : (
        <ul className="courses">
          {data.map((c) => (
            <li key={c.id}>
              <Link to={`/courses/${c.id}`}>{c.title ?? c.topic}</Link> <StatusBadge status={c.status} />
              <div className="muted small">
                {c.totalLessons > 0
                  ? `${c.succeededLessons}/${c.totalLessons} lessons${c.failedLessons ? `, ${c.failedLessons} failed` : ""}`
                  : "outline pending"}
                {" · "}
                {new Date(c.enrolledAt).toLocaleString()}
              </div>
            </li>
          ))}
        </ul>
      )}
    </section>
  );
}
