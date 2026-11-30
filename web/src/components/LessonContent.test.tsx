import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import type { LessonContent as Content } from "../api/types";
import { LessonContent } from "./LessonContent";

const content: Content = {
  title: "Consumer groups",
  objectives: ["Explain partition assignment"],
  blocks: [
    { type: "heading", level: 2, text: "Why groups" },
    { type: "paragraph", text: "Each partition goes to <b>one</b> consumer." },
    { type: "code", language: "java", code: 'consumer.subscribe(List.of("orders"));' },
    { type: "code", language: "brainfuck", code: "+++." },
    { type: "callout", variant: "tip", text: "Keep consumers <= partitions." },
    { type: "list", ordered: true, items: ["Join", "Sync"] },
  ],
  mcqs: [{ question: "Who owns a partition?", options: ["Everyone", "One consumer", "The broker", "Nobody"], answerIndex: 1, explanation: "One consumer per group." }],
};

describe("LessonContent", () => {
  it("renders every block type, with text never treated as HTML", () => {
    const { container } = render(<LessonContent content={content} />);
    expect(screen.getByRole("heading", { level: 2, name: "Why groups" })).toBeInTheDocument();
    expect(screen.getByText("Each partition goes to <b>one</b> consumer.")).toBeInTheDocument();
    expect(container.querySelector("b")).toBeNull();
    // Known language: highlighted spans; unknown: plain text.
    expect(container.querySelector("code.hljs .hljs-string")?.textContent).toBe('"orders"');
    expect(screen.getByText("+++.")).toBeInTheDocument();
    expect(container.querySelector(".callout-tip")).toHaveTextContent("Keep consumers <= partitions.");
    expect(container.querySelectorAll("ol li")).toHaveLength(2);
  });

  it("checks an MCQ answer and shows the explanation", async () => {
    render(<LessonContent content={content} />);
    await userEvent.click(screen.getByLabelText("Everyone"));
    expect(screen.getByRole("status")).toHaveTextContent("Not quite. One consumer per group.");
    expect(screen.getByLabelText("One consumer").closest("label")).toHaveClass("correct");
    await userEvent.click(screen.getByRole("button", { name: "Try again" }));
    await userEvent.click(screen.getByLabelText("One consumer"));
    expect(screen.getByRole("status")).toHaveTextContent("Correct.");
  });
});
