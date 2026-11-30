import type { Block, LessonContent as Content } from "../api/types";
import { CodeBlock } from "./CodeBlock";
import { McqCard } from "./McqCard";

/** Renders contracts/llm/lesson-content (schema version 1). All text is rendered as text, never HTML. */
export function LessonContent({ content }: { content: Content }) {
  return (
    <article className="lesson-content">
      {content.objectives.length > 0 && (
        <section className="objectives">
          <h3>You will learn</h3>
          <ul>
            {content.objectives.map((o, i) => (
              <li key={i}>{o}</li>
            ))}
          </ul>
        </section>
      )}
      {content.blocks.map((b, i) => (
        <BlockView key={i} block={b} />
      ))}
      {content.mcqs.length > 0 && (
        <section>
          <h2>Check your understanding</h2>
          {content.mcqs.map((m, i) => (
            <McqCard key={i} mcq={m} number={i + 1} />
          ))}
        </section>
      )}
    </article>
  );
}

function BlockView({ block }: { block: Block }) {
  switch (block.type) {
    case "heading":
      return block.level === 2 ? <h2>{block.text}</h2> : <h3>{block.text}</h3>;
    case "paragraph":
      return <p>{block.text}</p>;
    case "code":
      return <CodeBlock code={block.code} language={block.language} />;
    case "callout":
      return <aside className={`callout callout-${block.variant}`}>{block.text}</aside>;
    case "list": {
      const items = block.items.map((item, i) => <li key={i}>{item}</li>);
      return block.ordered ? <ol>{items}</ol> : <ul>{items}</ul>;
    }
    default:
      // A block type this client does not know (a newer schema): skip it rather than fail.
      return null;
  }
}
