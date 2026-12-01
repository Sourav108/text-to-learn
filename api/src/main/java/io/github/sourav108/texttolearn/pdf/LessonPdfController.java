package io.github.sourav108.texttolearn.pdf;

import io.github.sourav108.texttolearn.common.ApiException;
import io.github.sourav108.texttolearn.lesson.LessonRepository;
import io.github.sourav108.texttolearn.lesson.LessonView;
import io.github.sourav108.texttolearn.user.CurrentUser;
import io.github.sourav108.texttolearn.youtube.VideoQueries;
import io.github.sourav108.texttolearn.youtube.VideoService;
import java.nio.charset.StandardCharsets;
import java.text.Normalizer;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.CacheControl;
import org.springframework.http.ContentDisposition;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

/**
 * {@code GET /lessons/{id}/pdf}: the lesson as a PDF, generated on the server for each request
 * (lessons change only on regeneration, so nothing is stored). Same visibility as {@code GET
 * /lessons/{id}}: enrolled users only, others get 404. A lesson without content (not SUCCEEDED) or
 * in a content version this renderer does not know gets 409.
 */
@RestController
public class LessonPdfController {

  /** Content schema versions {@link LessonPdfRenderer} can render. */
  private static final int SUPPORTED_CONTENT_VERSION = 1;

  private final LessonRepository lessons;
  private final CurrentUser currentUser;
  private final JdbcClient jdbc;
  private final VideoService videos;
  private final LessonPdfRenderer renderer;

  public LessonPdfController(
      LessonRepository lessons,
      CurrentUser currentUser,
      JdbcClient jdbc,
      VideoService videos,
      LessonPdfRenderer renderer) {
    this.lessons = lessons;
    this.currentUser = currentUser;
    this.jdbc = jdbc;
    this.videos = videos;
    this.renderer = renderer;
  }

  private record ModuleInfo(
      String courseTitle, String courseTopic, String moduleTitle, String videoQuery) {}

  @GetMapping("/lessons/{id}/pdf")
  ResponseEntity<byte[]> pdf(@AuthenticationPrincipal Jwt jwt, @PathVariable UUID id) {
    LessonView lesson =
        lessons
            .findForUser(id, currentUser.id(jwt))
            .orElseThrow(() -> ApiException.notFound("lesson"));
    if (!"SUCCEEDED".equals(lesson.status()) || lesson.content() == null) {
      throw ApiException.conflict(
          "The lesson has no content yet, so there is nothing to export.",
          Map.<String, Object>of("lessonStatus", lesson.status()));
    }
    if (lesson.contentSchemaVersion() == null
        || lesson.contentSchemaVersion() != SUPPORTED_CONTENT_VERSION) {
      throw ApiException.conflict(
          "PDF export does not support this lesson's content version.",
          Map.<String, Object>of(
              "contentSchemaVersion", String.valueOf(lesson.contentSchemaVersion())));
    }
    ModuleInfo info =
        jdbc.sql(
                """
                SELECT c.title AS course_title, c.topic_display AS course_topic,
                       m.title AS module_title, m.video_query
                FROM modules m JOIN courses c ON c.id = m.course_id
                WHERE m.id = :m
                """)
            .param("m", lesson.moduleId())
            .query((rs, i) ->
                new ModuleInfo(
                    rs.getString("course_title"),
                    rs.getString("course_topic"),
                    rs.getString("module_title"),
                    rs.getString("video_query")))
            .single();

    byte[] pdf =
        renderer.render(
            new LessonPdf(
                info.courseTitle() != null ? info.courseTitle() : info.courseTopic(),
                lesson.modulePosition(),
                info.moduleTitle(),
                lesson.position(),
                lesson.content(),
                lesson.generatedBy() == null
                    ? null
                    : lesson.generatedBy().provider() + "/" + lesson.generatedBy().model(),
                videos.cachedFor(info.videoQuery()),
                info.videoQuery() == null ? null : VideoQueries.searchUrl(info.videoQuery())));

    return ResponseEntity.ok()
        .contentType(MediaType.APPLICATION_PDF)
        .cacheControl(CacheControl.noStore().cachePrivate())
        .header(
            "Content-Disposition",
            ContentDisposition.attachment()
                .filename(fileName(lesson), StandardCharsets.UTF_8)
                .build()
                .toString())
        .body(pdf);
  }

  /** "m2-l3-closures-in-javascript.pdf": ASCII, so every browser saves it under that name. */
  static String fileName(LessonView lesson) {
    String slug =
        Normalizer.normalize(lesson.title(), Normalizer.Form.NFKD)
            .replaceAll("\\p{M}", "")
            .toLowerCase(Locale.ROOT)
            .replaceAll("[^a-z0-9]+", "-")
            .replaceAll("(^-+|-+$)", "");
    if (slug.length() > 60) {
      slug = slug.substring(0, 60).replaceAll("-+$", "");
    }
    String prefix = "m" + lesson.modulePosition() + "-l" + lesson.position();
    return (slug.isEmpty() ? prefix : prefix + "-" + slug) + ".pdf";
  }
}
