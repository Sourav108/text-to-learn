import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter, Route, Routes } from "react-router";
import { AuthContext, type AuthState } from "../auth/auth";
import { PromptForm } from "./PromptForm";

const auth: AuthState = {
  mode: "dev", loading: false, signedIn: true, userLabel: "dev|t", error: null,
  signIn: async () => {}, signOut: () => {}, getToken: async () => "t",
};

function renderForm() {
  return render(
    <AuthContext.Provider value={auth}>
      <MemoryRouter>
        <Routes>
          <Route path="/" element={<PromptForm />} />
          <Route path="/courses/:id" element={<p>course page</p>} />
        </Routes>
      </MemoryRouter>
    </AuthContext.Provider>,
  );
}

const respond = (status: number, body: object, headers: Record<string, string> = {}) =>
  new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json", ...headers } });

describe("PromptForm", () => {
  afterEach(() => vi.unstubAllGlobals());

  it("shows the running course on 409", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => respond(409, { detail: "A generation is already running", jobId: "j9", courseId: "c9" })));
    renderForm();
    await userEvent.type(screen.getByLabelText(/what do you want to learn/i), "Raft");
    await userEvent.click(screen.getByRole("button", { name: "Generate course" }));
    expect(await screen.findByRole("link", { name: "Follow it" })).toHaveAttribute("href", "/courses/c9");
  });

  it("disables the button for Retry-After on 429", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => respond(429, { detail: "Daily generation limit reached" }, { "Retry-After": "3700" })));
    renderForm();
    await userEvent.type(screen.getByLabelText(/what do you want to learn/i), "Raft");
    await userEvent.click(screen.getByRole("button", { name: "Generate course" }));
    expect(await screen.findByText(/try again in 1h 1m/)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /wait 1h 1m/i })).toBeDisabled();
  });

  it("reuses the Idempotency-Key when the same topic is retried after a network error", async () => {
    const fetchMock = vi
      .fn()
      .mockRejectedValueOnce(new TypeError("Failed to fetch"))
      .mockResolvedValueOnce(respond(202, { jobId: "j1", courseId: "c1", deduplicated: false }));
    vi.stubGlobal("fetch", fetchMock);
    renderForm();
    await userEvent.type(screen.getByLabelText(/what do you want to learn/i), "Raft");
    await userEvent.click(screen.getByRole("button", { name: "Generate course" }));
    expect(await screen.findByText(/could not reach the api/i)).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Generate course" }));
    expect(await screen.findByText("course page")).toBeInTheDocument();
    const keys = fetchMock.mock.calls.map((c) => new Headers((c[1] as RequestInit).headers).get("Idempotency-Key"));
    expect(keys[0]).toBeTruthy();
    expect(keys[1]).toBe(keys[0]);
  });
});
