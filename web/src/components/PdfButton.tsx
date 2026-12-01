import { useState } from "react";
import { api } from "../api/client";
import { useAuth } from "../auth/auth";
import { ErrorBox } from "./ErrorBox";

/**
 * Downloads GET /lessons/{id}/pdf. The request needs the bearer token, so a plain link cannot do
 * it: the PDF is fetched as a blob and saved through a temporary object URL.
 */
export function PdfButton({ lessonId, fileName }: { lessonId: string; fileName: string }) {
  const { getToken } = useAuth();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<unknown>(null);

  const download = async () => {
    setBusy(true);
    setError(null);
    try {
      const blob = await api(getToken).getLessonPdf(lessonId);
      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = fileName;
      document.body.appendChild(a);
      a.click();
      a.remove();
      setTimeout(() => URL.revokeObjectURL(url), 10_000);
    } catch (e) {
      setError(e);
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="lesson-actions">
      <button type="button" onClick={() => void download()} disabled={busy}>
        {busy ? "Preparing PDF…" : "Download PDF"}
      </button>
      {error !== null && <ErrorBox error={error} />}
    </div>
  );
}
