import { useState } from "react";
import type { Mcq } from "../api/types";

export function McqCard({ mcq, number }: { mcq: Mcq; number: number }) {
  const [chosen, setChosen] = useState<number | null>(null);
  const answered = chosen !== null;
  return (
    <fieldset className="mcq">
      <legend>
        Q{number}. {mcq.question}
      </legend>
      {mcq.options.map((option, i) => {
        const state = !answered ? "" : i === mcq.answerIndex ? "correct" : i === chosen ? "wrong" : "";
        return (
          <label key={i} className={`option ${state}`}>
            <input type="radio" name={`mcq-${number}`} checked={chosen === i} disabled={answered} onChange={() => setChosen(i)} />
            {option}
          </label>
        );
      })}
      {answered && (
        <p className="explanation" role="status">
          <strong>{chosen === mcq.answerIndex ? "Correct." : "Not quite."}</strong> {mcq.explanation}{" "}
          <button type="button" className="link" onClick={() => setChosen(null)}>
            Try again
          </button>
        </p>
      )}
    </fieldset>
  );
}
