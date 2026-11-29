package io.github.sourav108.texttolearn.outline;

import io.github.sourav108.texttolearn.event.EventReader;
import io.github.sourav108.texttolearn.event.Topics;
import io.github.sourav108.texttolearn.pipeline.PipelineProperties;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consumes {@code course.outlined}. The offset is committed after the listener returns, that is
 * after the database transaction committed, so a crash means redelivery, never loss. Failures are
 * handled by the container's error handler (see KafkaConfig): invalid events go straight to {@code
 * course.outlined.dlq}, other errors are retried first.
 */
@Component
@ConditionalOnProperty(name = PipelineProperties.MODE, havingValue = "async")
public class CourseOutlinedListener {

  private final EventReader reader;
  private final CourseOutlinedService service;

  public CourseOutlinedListener(EventReader reader, CourseOutlinedService service) {
    this.reader = reader;
    this.service = service;
  }

  // idIsGroup=false: the group is spring.kafka.consumer.group-id (ttl-api), not the listener id.
  @KafkaListener(id = "course-outlined", idIsGroup = false, topics = Topics.COURSE_OUTLINED)
  public void onCourseOutlined(ConsumerRecord<String, String> record) {
    service.apply(reader.read(record, Topics.COURSE_OUTLINED));
  }
}
