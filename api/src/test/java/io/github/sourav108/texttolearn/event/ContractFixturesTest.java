package io.github.sourav108.texttolearn.generation;

import static org.assertj.core.api.Assertions.assertThat;

import com.networknt.schema.Error;
import com.networknt.schema.Schema;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import io.github.sourav108.texttolearn.generation.GenerationProperties.Range;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/** The stub must produce what the real worker will: data valid against contracts/llm. */
class StubGeneratorContractTest {

  private final JsonMapper json = JsonMapper.builder().build();
  private final StubCourseGenerator stub = new StubCourseGenerator(json);

  private static Schema schema(String name) throws IOException {
    Path path = Path.of(System.getProperty("contracts.dir"), "llm", name);
    try (InputStream in = Files.newInputStream(path)) {
      return SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12).getSchema(in);
    }
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "Kafka",
        "C++",
        "a topic that is exactly long enough to need shortening in titles because it goes on and on"
      })
  void outlineAndLessonsMatchTheContracts(String topic) throws IOException {
    GeneratedCourse course =
        stub.generate(
            new GenerationRequest(topic, topic.toLowerCase(), 1, new Range(3, 6), new Range(3, 5)));

    ObjectNode outline = json.createObjectNode();
    outline.put("title", course.title());
    outline.put("description", course.description());
    ArrayNode modules = outline.putArray("modules");
    for (GeneratedCourse.Module m : course.modules()) {
      ObjectNode module = modules.addObject();
      module.put("title", m.title());
      m.objectives().forEach(module.putArray("objectives")::add);
      module.put("videoQuery", m.videoQuery());
      ArrayNode lessons = module.putArray("lessons");
      m.lessons().forEach(l -> lessons.addObject().put("title", l.title()));
    }
    List<Error> outlineErrors = schema("course-outline.schema.json").validate(outline);
    assertThat(outlineErrors).as("outline errors").isEmpty();

    Schema lessonSchema = schema("lesson-content.schema.json");
    for (GeneratedCourse.Module m : course.modules()) {
      for (GeneratedCourse.Lesson l : m.lessons()) {
        assertThat(lessonSchema.validate(l.content())).as("lesson %s", l.title()).isEmpty();
      }
    }
  }

  /** Guards against a vacuous pass: the validator must accept and reject the CI fixtures. */
  @ParameterizedTest
  @ValueSource(strings = {"course-outline", "lesson-content"})
  void validatorAgreesWithTheContractFixtures(String name) throws IOException {
    Schema schema = schema(name + ".schema.json");
    Path examples = Path.of(System.getProperty("contracts.dir"), "examples", "llm");
    assertThat(schema.validate(json.readTree(examples.resolve(name + ".valid.json").toFile())))
        .isEmpty();
    assertThat(schema.validate(json.readTree(examples.resolve(name + ".invalid.json").toFile())))
        .isNotEmpty();
  }
}
