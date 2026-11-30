import { lazy, Suspense, useState, type FormEvent } from "react";
import { BrowserRouter, Link, Route, Routes } from "react-router";
import { useAuth } from "./auth/auth";
import { Loading } from "./components/ErrorBox";
import { CoursePage } from "./pages/CoursePage";
import { HomePage } from "./pages/HomePage";

// The lesson viewer carries highlight.js: loaded only when a lesson is opened.
const LessonPage = lazy(() => import("./pages/LessonPage").then((m) => ({ default: m.LessonPage })));

export function App() {
  const auth = useAuth();
  return (
    <BrowserRouter>
      <header className="top">
        <Link to="/" className="brand">
          Text-to-Learn
        </Link>
        {auth.signedIn && (
          <span>
            <span className="muted small">{auth.userLabel}</span>{" "}
            <button type="button" className="link" onClick={auth.signOut}>
              Sign out
            </button>
          </span>
        )}
      </header>
      <main>
        {auth.loading ? (
          <Loading what="your session" />
        ) : !auth.signedIn ? (
          <SignIn />
        ) : (
          <Routes>
            <Route path="/" element={<HomePage />} />
            <Route path="/courses/:courseId" element={<CoursePage />} />
            <Route
              path="/courses/:courseId/lessons/:lessonId"
              element={
                <Suspense fallback={<Loading what="the lesson viewer" />}>
                  <LessonPage />
                </Suspense>
              }
            />
            <Route path="*" element={<p>Page not found. <Link to="/">Home</Link></p>} />
          </Routes>
        )}
      </main>
    </BrowserRouter>
  );
}

function SignIn() {
  const auth = useAuth();
  const [name, setName] = useState("alice");
  const [busy, setBusy] = useState(false);
  const submit = async (e: FormEvent) => {
    e.preventDefault();
    setBusy(true);
    await auth.signIn(name);
    setBusy(false);
  };
  return (
    <section className="signin">
      <h1>Generate a course from a topic</h1>
      {auth.mode === "auth0" ? (
        <button type="button" onClick={() => void auth.signIn()}>
          Sign in with Google
        </button>
      ) : (
        <form onSubmit={submit}>
          <p className="muted">
            Dev sign-in (no Auth0 configured): tokens are minted by the dev server for the local compose stack. Each name is a separate user.
          </p>
          <div className="row">
            <input aria-label="Dev user name" value={name} onChange={(e) => setName(e.target.value)} />
            <button type="submit" disabled={busy}>
              Sign in as dev|{name.trim().toLowerCase() || "…"}
            </button>
          </div>
        </form>
      )}
      {auth.error && (
        <p className="error" role="alert">
          {auth.error}
        </p>
      )}
    </section>
  );
}
