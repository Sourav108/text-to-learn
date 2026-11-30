import { ApiError } from "../api/client";

/** An error with what the user can do about it. */
export function ErrorBox({ error, onRetry }: { error: unknown; onRetry?: () => void }) {
  const message =
    error instanceof ApiError
      ? `${error.status === 404 ? "Not found" : `Error ${error.status}`}: ${error.message}`
      : error instanceof TypeError
        ? "Could not reach the API. Is the compose stack running?"
        : error instanceof Error
          ? error.message
          : String(error);
  return (
    <div className="error" role="alert">
      <span>{message}</span>
      {onRetry && (
        <button type="button" className="link" onClick={onRetry}>
          Try again
        </button>
      )}
    </div>
  );
}

export function Loading({ what }: { what: string }) {
  return (
    <p className="muted" aria-busy="true">
      Loading {what}…
    </p>
  );
}
