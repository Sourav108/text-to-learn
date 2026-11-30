package io.github.sourav108.texttolearn.youtube;

import com.fasterxml.jackson.annotation.JsonIgnore;

/** One search result, as cached in {@code video_cache.results} and served with a module. */
public record Video(String videoId, String title, String channelTitle, String thumbnailUrl) {

  /** Not serialised: clients build it from {@code videoId}. */
  @JsonIgnore
  public String url() {
    return "https://www.youtube.com/watch?v=" + videoId;
  }
}
