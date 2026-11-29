package io.github.sourav108.texttolearn.event;

import com.networknt.schema.Error;
import com.networknt.schema.Schema;
import com.networknt.schema.SchemaLocation;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

/**
 * The event contracts, loaded from the classpath ({@code contracts/}, put there from the repo's
 * contracts/ directory by Gradle). Every {@code $id} under the contracts prefix is served from the
 * classpath, never fetched.
 */
@Component
public class EventSchemas {

  static final String ID_PREFIX = "https://github.com/Sourav108/text-to-learn/blob/main/contracts/";

  private final SchemaRegistry registry =
      SchemaRegistry.withDefaultDialect(
          SpecificationVersion.DRAFT_2020_12,
          b ->
              b.schemas(
                  id -> id.startsWith(ID_PREFIX) ? read(id.substring(ID_PREFIX.length())) : null));
  private final Map<String, Schema> byType = new ConcurrentHashMap<>();

  /** Schema violations of {@code event} against {@code events/<type>.schema.json}. */
  public List<String> validate(String type, JsonNode event) {
    Schema schema =
        byType.computeIfAbsent(
            type,
            t -> registry.getSchema(SchemaLocation.of(ID_PREFIX + "events/" + t + ".schema.json")));
    return schema.validate(event).stream().map(Error::toString).toList();
  }

  private static String read(String path) {
    ClassPathResource resource = new ClassPathResource("contracts/" + path);
    if (!resource.exists()) {
      return null;
    }
    try (InputStream in = resource.getInputStream()) {
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
