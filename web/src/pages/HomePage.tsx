import { CourseList } from "../components/CourseList";
import { PromptForm } from "../components/PromptForm";

export function HomePage() {
  return (
    <>
      <PromptForm />
      <CourseList />
    </>
  );
}
