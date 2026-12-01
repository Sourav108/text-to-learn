// k6 load test against the compose stack with the fake LLM provider (PLAN.md, Measurable
// Outcomes): p95 latency of POST /courses and GET /courses/{id}, and the dedupe hit rate for a
// stated topic distribution. Run it through loadtest/run.sh, which mints the tokens.
//
// Topic distribution: Zipf (s = ZIPF_S, default 1.0) over the 50 topics below; each request picks
// one of six wording variants of its topic (case, spacing, punctuation), which normalise to the
// same course. A "hit" is a 202 with deduplicated: true: the request joined an existing course
// (ready or still generating) and cost no LLM call.
import http from "k6/http";
import { check, sleep } from "k6";
import { Counter, Rate } from "k6/metrics";

const BASE = __ENV.BASE_URL || "http://localhost:8080";
const ZIPF_S = Number(__ENV.ZIPF_S || "1.0");
const tokens = JSON.parse(open(__ENV.TOKENS || "./tokens.json"));

const TOPICS = [
  "Kafka consumer groups", "Rust ownership", "Python decorators", "Go concurrency", "SQL joins",
  "Linear regression", "TCP congestion control", "React hooks", "Docker networking", "Kubernetes pods",
  "Binary search trees", "Dynamic programming", "Raft consensus", "CAP theorem", "OAuth 2.0",
  "JWT authentication", "Postgres indexes", "Redis data structures", "GraphQL basics", "REST API design",
  "Big O notation", "Hash tables", "Graph algorithms", "Neural networks", "Gradient descent",
  "Bayes theorem", "Linux file permissions", "Git branching", "CSS grid", "TypeScript generics",
  "Java streams", "Spring Boot basics", "C++ smart pointers", "C# async await", ".NET dependency injection",
  "Event sourcing", "CQRS", "Microservices", "Circuit breakers", "Rate limiting",
  "Bloom filters", "Consistent hashing", "MapReduce", "Paxos", "Vector clocks",
  "Public key cryptography", "TLS handshake", "DNS resolution", "HTTP/2", "WebSockets",
];

function variant(topic, n) {
  switch (n) {
    case 0: return topic;
    case 1: return topic.toLowerCase();
    case 2: return topic.toUpperCase();
    case 3: return `  ${topic}  `;
    case 4: return `${topic}!`;
    default: return `"${topic}"?`;
  }
}

// Cumulative Zipf weights.
const cdf = [];
{
  let sum = 0;
  for (let k = 1; k <= TOPICS.length; k++) sum += 1 / Math.pow(k, ZIPF_S);
  let acc = 0;
  for (let k = 1; k <= TOPICS.length; k++) {
    acc += 1 / Math.pow(k, ZIPF_S) / sum;
    cdf.push(acc);
  }
}
function zipfTopic() {
  const u = Math.random();
  for (let i = 0; i < cdf.length; i++) if (u <= cdf[i]) return TOPICS[i];
  return TOPICS[TOPICS.length - 1];
}

const dedupeHit = new Rate("dedupe_hit");
const outcomes = new Counter("post_courses_outcome");

http.setResponseCallback(http.expectedStatuses(200, 202, 409, 429));

export const options = {
  scenarios: {
    learners: {
      executor: "ramping-vus",
      startVUs: 0,
      stages: [
        { duration: __ENV.RAMP || "30s", target: Number(__ENV.VUS || "30") },
        { duration: __ENV.HOLD || "2m", target: Number(__ENV.VUS || "30") },
        { duration: "15s", target: 0 },
      ],
      gracefulRampDown: "10s",
    },
  },
  // Loose on purpose: they flag a regression, they are not an SLO.
  thresholds: {
    "http_req_duration{name:POST /courses}": ["p(95)<1000"],
    "http_req_duration{name:GET /courses/{id}}": ["p(95)<500"],
    "http_req_duration{name:GET /courses}": ["p(95)<500"],
    http_req_failed: ["rate<0.01"],
  },
  summaryTrendStats: ["avg", "med", "p(90)", "p(95)", "p(99)", "max"],
};

export default function () {
  const token = tokens.users[Math.floor(Math.random() * tokens.users.length)];
  const auth = { Authorization: `Bearer ${token}` };
  const topic = variant(zipfTopic(), Math.floor(Math.random() * 6));

  const res = http.post(`${BASE}/courses`, JSON.stringify({ topic }), {
    headers: { ...auth, "Content-Type": "application/json", "Idempotency-Key": `k6-${__VU}-${__ITER}-${Date.now()}` },
    tags: { name: "POST /courses" },
  });
  outcomes.add(1, { status: String(res.status) });
  check(res, { "POST /courses answered 202, 409 or 429": (r) => [202, 409, 429].includes(r.status) });
  if (res.status !== 202) {
    sleep(1);
    return;
  }
  const body = res.json();
  dedupeHit.add(body.deduplicated === true);

  // A learner opens the course and checks on it a few times while it generates.
  for (let i = 0; i < 3; i++) {
    const course = http.get(`${BASE}/courses/${body.courseId}`, { headers: auth, tags: { name: "GET /courses/{id}" } });
    check(course, { "GET /courses/{id} 200": (r) => r.status === 200 });
    sleep(0.5 + Math.random());
  }
  const list = http.get(`${BASE}/courses`, { headers: auth, tags: { name: "GET /courses" } });
  check(list, { "GET /courses 200": (r) => r.status === 200 });
  sleep(Math.random());
}

export function handleSummary(data) {
  const m = data.metrics;
  const p = (name, stat) => {
    const metric = m[`http_req_duration{name:${name}}`];
    return metric ? metric.values[stat].toFixed(1) : "n/a";
  };
  const rows = ["POST /courses", "GET /courses/{id}", "GET /courses"]
    .map((n) => `| ${n} | ${p(n, "med")} | ${p(n, "p(95)")} | ${p(n, "p(99)")} |`)
    .join("\n");
  const reqs = m.http_reqs.values;
  const text = [
    "",
    "| Endpoint | median ms | p95 ms | p99 ms |",
    "|---|---|---|---|",
    rows,
    "",
    `Requests: ${reqs.count} (${reqs.rate.toFixed(1)}/s); failed (not 2xx/409/429): ${(m.http_req_failed.values.rate * 100).toFixed(2)}%`,
    `Dedupe hit rate (k6 view, 202s only): ${m.dedupe_hit ? (m.dedupe_hit.values.rate * 100).toFixed(1) : "n/a"}% of ${m.dedupe_hit ? m.dedupe_hit.values.passes + m.dedupe_hit.values.fails : 0}`,
    `Topic distribution: Zipf s=${ZIPF_S} over ${TOPICS.length} topics x 6 wording variants; ${tokens.users.length} users`,
    "",
  ].join("\n");
  return { stdout: text, [__ENV.SUMMARY_OUT || "summary.json"]: JSON.stringify(data, null, 2) };
}
