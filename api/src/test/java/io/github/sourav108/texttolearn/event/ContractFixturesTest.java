package io.github.sourav108.texttolearn.event;

import static org.assertj.core.api.Assertions.assertThat;

import com.networknt.schema.Schema;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.json.JsonMapper;

/**
 * Guards against a vacuous pass: the validators the API uses (and the tests' fake worker checks its
 * events with) must accept and reject the same fixtures as the contracts CI job.
 */
class ContractFixturesTest {

  private final JsonMapper json = JsonMapper.builder().build();
  private final Path contracts = Path.of(System.getProperty("contracts.dir"));

  @ParameterizedTest
  @ValueSource(
      strings = {"course.requested", "course.outlined", "lesson.requested", "lesson.completed"})
  void eventSchemasAgreeWithTheContractFixtures(String type) throws IOException {
    EventSchemas schemas = new EventSchemas();
    Path examples = contracts.resolve("examples/events");
    assertThat(
            schemas.validate(type, json.readTree(examples.resolve(type + ".valid.json").toFile())))
        .isEmpty();
    assertThat(
            schemas.validate(
                type, json.readTree(examples.resolve(type + ".invalid.json").toFile())))
        .isNotEmpty();
  }

  @ParameterizedTest
  @ValueSource(strings = {"course-outline", "lesson-content"})
  void llmSchemasAgreeWithTheContractFixtures(String name) throws IOException {
    Schema schema;
    try (InputStream in = Files.newInputStream(contracts.resolve("llm/" + name + ".schema.json"))) {
      schema = SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12).getSchema(in);
    }
    Path examples = contracts.resolve("examples/llm");
    assertThat(schema.validate(json.readTree(examples.resolve(name + ".valid.json").toFile())))
        .isEmpty();
    assertThat(schema.validate(json.readTree(examples.resolve(name + ".invalid.json").toFile())))
        .isNotEmpty();
  }
}
