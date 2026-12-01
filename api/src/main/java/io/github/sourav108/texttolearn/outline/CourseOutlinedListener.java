package io.github.sourav108.texttolearn.outline;

import io.github.sourav108.texttolearn.event.EventReader;
import io.github.sourav108.texttolearn.event.Topics;
import io.github.sourav108.texttolearn.youtube.VideoService;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consumes {@code course.outlined}. The offset is committed after the listener returns, that is
 * after the database transaction committed, so a crash means redelivery, never loss. Failures are
 * handled by the container's error handler (see KafkaConfig): invalid events go straight to {@code
 * course.outlined.dlq}, other errors are retried first.
 *
 * <p>Once the outline is committed, its module videos are looked up in the background ({@link
 * VideoService}): outside the transaction, so YouTube can never block or fail lesson fan-out. A
 * duplicate (IGNORED) event triggers the lookup too, which costs no quota when the cache already
 * has the results and catches up if the API died between commit and lookup.
 */
@Component
public class CourseOutlinedListener {

  private final EventReader reader;
  private final CourseOutlinedService service;
  private final VideoService videos;

  public CourseOutlinedListener(
      EventReader reader, CourseOutlinedService service, VideoService videos) {
    this.reader = reader;
    this.service = service;
    this.videos = videos;
  }

  // idIsGroup=false: the group is spring.kafka.consumer.group-id (ttl-api), not the listener id.
  @KafkaListener(id = "course-outlined", idIsGroup = false, topics = Topics.COURSE_OUTLINED)
  public void onCourseOutlined(ConsumerRecord<String, String> record) {
    var event = reader.read(record, Topics.COURSE_OUTLINED);
    if (service.apply(event) != CourseOutlinedService.Result.FAILED) {
      videos.resolveLater(UUID.fromString(event.path("courseId").asString()));
    }
  }
}
