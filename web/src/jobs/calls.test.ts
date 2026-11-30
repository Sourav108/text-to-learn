import type { LlmCall } from "../api/types";
import { analyseCalls } from "./calls";

let n = 0;
const call = (eventId: string, lessonId: string | null, provider: string, outcome: LlmCall["outcome"], purpose: LlmCall["purpose"] = "LESSON", model = `${provider}-m`): LlmCall => ({
  eventId, seq: n++, lessonId, purpose, provider, model, outcome, latencyMs: 10, promptTokens: 1, completionTokens: 2, createdAt: "2026-11-30T12:00:00Z",
});

describe("analyseCalls", () => {
  it("finds failed calls, repairs, failover and redeliveries per task", () => {
    const { tasks, events } = analyseCalls([
      call("o1", null, "gemini", "OK", "OUTLINE"),
      call("e1", "a", "gemini", "ERROR"),
      call("e1", "a", "groq", "INVALID_SCHEMA"),
      call("e1", "a", "groq", "OK", "REPAIR"),
      call("e2", "b", "gemini", "RATE_LIMITED"),
      call("e3", "b", "gemini", "OK"),
    ]);
    const a = tasks.get("a")!;
    expect(a).toMatchObject({ calls: 3, failedCalls: 2, repairs: 1, deliveries: 1, providers: ["gemini/gemini-m", "groq/groq-m"], failedOver: true, tokens: 9 });
    const b = tasks.get("b")!;
    expect(b).toMatchObject({ calls: 2, failedCalls: 1, deliveries: 2, failedOver: false });
    expect(tasks.get(null)).toMatchObject({ calls: 1, failedCalls: 0 });
    expect(events.map((e) => `${e.lessonId}:${e.kind}`)).toEqual([
      "a:failed", "a:failover", "a:failed", "a:repair", "b:failed", "b:redelivery",
    ]);
  });

  it("calls a model change within one provider a model switch, not a failover", () => {
    const { tasks, events } = analyseCalls([
      call("e1", "a", "fake", "ERROR", "LESSON", "fake-1"),
      call("e1", "a", "fake", "OK", "LESSON", "fake-2"),
    ]);
    expect(tasks.get("a")).toMatchObject({ failedOver: false, switchedModel: true, providers: ["fake/fake-1", "fake/fake-2"] });
    expect(events.map((e) => e.text)).toContain("model switch fake/fake-1 → fake/fake-2");
  });

  it("does not call a provider change across deliveries a failover", () => {
    const { tasks } = analyseCalls([call("e1", "a", "gemini", "ERROR"), call("e2", "a", "groq", "OK")]);
    expect(tasks.get("a")?.failedOver).toBe(false);
  });
});
