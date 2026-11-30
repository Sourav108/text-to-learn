package io.github.sourav108.texttolearn.lesson;

import io.github.sourav108.texttolearn.event.EventReader;
import io.github.sourav108.texttolearn.event.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consumes {@code lesson.completed} (keyed by course id, so one course's results arrive in order).
 * The offset is committed after the database transaction, so a crash means redelivery, never loss.
 * Failures follow the same rules as {@code course.outlined} (see KafkaConfig): invalid events go
 * straight to {@code lesson.completed.dlq}, other errors are retried first.
 */
@Component
public class LessonCompletedListener {

  private final EventReader reader;
  private final LessonCompletedService service;

  public LessonCompletedListener(EventReader reader, LessonCompletedService service) {
    this.reader = reader;
    this.service = service;
  }

  // idIsGroup=false: the group is spring.kafka.consumer.group-id (ttl-api), not the listener id.
  @KafkaListener(id = "lesson-completed", idIsGroup = false, topics = Topics.LESSON_COMPLETED)
  public void onLessonCompleted(ConsumerRecord<String, String> record) {
    service.apply(reader.read(record, Topics.LESSON_COMPLETED));
  }
}
