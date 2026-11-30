import type { LlmCall } from "../api/types";

/** What the calls say about one lesson (or the outline, `lessonId` null). */
export interface TaskStats {
  lessonId: string | null;
  calls: number;
  /** Calls that did not return usable output (anything but OK). */
  failedCalls: number;
  repairs: number;
  /** Result events: more than one means the task was delivered again (sweeper, crash, replay). */
  deliveries: number;
  /** provider/model pairs in the order they were first used. */
  providers: string[];
  /** Moved to another provider within one delivery (e.g. Gemini → Groq). */
  failedOver: boolean;
  /**
   * Moved to another model of the same provider within one delivery: Groq's per-model rotation
   * on 429, or the next fake in a `fake,fake` chain (fakes differ only by model).
   */
  switchedModel: boolean;
  latencyMs: number;
  tokens: number;
}

export interface CallEvent {
  at: string;
  lessonId: string | null;
  kind: "failed" | "repair" | "failover" | "model-switch" | "redelivery";
  text: string;
}

const describe = (c: LlmCall) => `${c.provider}/${c.model}`;

/** Per-task statistics and the notable events (failures, repairs, failovers, redeliveries). */
export function analyseCalls(calls: LlmCall[]): { tasks: Map<string | null, TaskStats>; events: CallEvent[] } {
  const tasks = new Map<string | null, TaskStats>();
  const events: CallEvent[] = [];
  const seenEvents = new Map<string | null, Set<string>>();
  const lastInEvent = new Map<string, LlmCall>();

  for (const c of calls) {
    let t = tasks.get(c.lessonId);
    if (!t) {
      t = {
        lessonId: c.lessonId, calls: 0, failedCalls: 0, repairs: 0, deliveries: 0,
        providers: [], failedOver: false, switchedModel: false, latencyMs: 0, tokens: 0,
      };
      tasks.set(c.lessonId, t);
    }
    let ev = seenEvents.get(c.lessonId);
    if (!ev) seenEvents.set(c.lessonId, (ev = new Set()));
    if (!ev.has(c.eventId)) {
      ev.add(c.eventId);
      t.deliveries += 1;
      if (t.deliveries > 1) {
        events.push({ at: c.createdAt, lessonId: c.lessonId, kind: "redelivery", text: `delivered again (delivery ${t.deliveries})` });
      }
    }
    const prev = lastInEvent.get(c.eventId);
    if (prev && prev.provider !== c.provider) {
      t.failedOver = true;
      events.push({ at: c.createdAt, lessonId: c.lessonId, kind: "failover", text: `failover ${describe(prev)} → ${describe(c)}` });
    } else if (prev && prev.model !== c.model) {
      t.switchedModel = true;
      events.push({ at: c.createdAt, lessonId: c.lessonId, kind: "model-switch", text: `model switch ${describe(prev)} → ${describe(c)}` });
    }
    lastInEvent.set(c.eventId, c);

    t.calls += 1;
    t.latencyMs += c.latencyMs;
    t.tokens += c.promptTokens + c.completionTokens;
    if (!t.providers.includes(describe(c))) t.providers.push(describe(c));
    if (c.purpose === "REPAIR") {
      t.repairs += 1;
      events.push({ at: c.createdAt, lessonId: c.lessonId, kind: "repair", text: `repair call on ${describe(c)}: ${c.outcome}` });
    }
    if (c.outcome !== "OK") {
      t.failedCalls += 1;
      if (c.purpose !== "REPAIR") {
        events.push({ at: c.createdAt, lessonId: c.lessonId, kind: "failed", text: `${c.purpose.toLowerCase()} call on ${describe(c)}: ${c.outcome}` });
      }
    }
  }
  return { tasks, events };
}
