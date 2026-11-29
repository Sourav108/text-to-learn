package io.github.sourav108.texttolearn.generation;

import io.github.sourav108.texttolearn.generation.GenerationProperties.Range;

/** What the generator needs to produce one course. Mirrors the course.requested payload. */
public record GenerationRequest(
    String topic, String topicNorm, int promptVersion, Range modules, Range lessonsPerModule) {}
