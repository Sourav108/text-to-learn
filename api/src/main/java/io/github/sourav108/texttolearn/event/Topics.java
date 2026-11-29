package io.github.sourav108.texttolearn.event;

/** Kafka topic names, as declared in deploy/kafka/topics.txt. */
public final class Topics {

  public static final String COURSE_REQUESTED = "course.requested";
  public static final String COURSE_OUTLINED = "course.outlined";
  public static final String LESSON_REQUESTED = "lesson.requested";
  public static final String LESSON_COMPLETED = "lesson.completed";

  /** Suffix of each consumed topic's dead-letter topic. */
  public static final String DLQ_SUFFIX = ".dlq";

  private Topics() {}

  public static String dlq(String topic) {
    return topic + DLQ_SUFFIX;
  }
}
