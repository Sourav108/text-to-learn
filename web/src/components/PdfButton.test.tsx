import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { AuthContext, type AuthState } from "../auth/auth";
import { PdfButton } from "./PdfButton";

const auth: AuthState = {
  mode: "dev", loading: false, signedIn: true, userLabel: "dev|t", error: null,
  signIn: async () => {}, signOut: () => {}, getToken: async () => "tok",
};

describe("PdfButton", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("fetches the PDF with the bearer token and saves it", async () => {
    // Bytes, not a jsdom Blob: Node 22's Response cannot read a jsdom Blob (it has no stream()).
    const fetchMock = vi.fn(
      async () => new Response(new TextEncoder().encode("%PDF-1.4"), { status: 200, headers: { "Content-Type": "application/pdf" } }),
    );
    vi.stubGlobal("fetch", fetchMock);
    const createObjectURL = vi.fn(() => "blob:pdf");
    vi.stubGlobal("URL", Object.assign(URL, { createObjectURL, revokeObjectURL: vi.fn() }));
    const click = vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(() => {});

    render(
      <AuthContext.Provider value={auth}>
        <PdfButton lessonId="l1" fileName="lesson.pdf" />
      </AuthContext.Provider>,
    );
    await userEvent.click(screen.getByRole("button", { name: "Download PDF" }));

    await waitFor(() => expect(click).toHaveBeenCalled());
    const [url, init] = fetchMock.mock.calls[0] as unknown as [string, RequestInit];
    expect(url).toMatch(/\/lessons\/l1\/pdf$/);
    expect(new Headers(init.headers).get("Authorization")).toBe("Bearer tok");
    expect(createObjectURL).toHaveBeenCalled();
  });

  it("shows the API's problem detail when the export fails", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => new Response(JSON.stringify({ detail: "The lesson has no content yet" }), { status: 409 })),
    );
    render(
      <AuthContext.Provider value={auth}>
        <PdfButton lessonId="l1" fileName="lesson.pdf" />
      </AuthContext.Provider>,
    );
    await userEvent.click(screen.getByRole("button", { name: "Download PDF" }));
    expect(await screen.findByText(/no content yet/)).toBeInTheDocument();
  });
});
