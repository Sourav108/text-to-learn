import type { ModuleView } from "../api/types";

/**
 * A module's YouTube videos, looked up and cached by the API (one search per module). Without any
 * (lookup pending, no key, quota exhausted or an error), a plain YouTube search link instead.
 */
export function ModuleVideos({ module }: { module: Pick<ModuleView, "videos" | "videoSearchUrl"> }) {
  if (module.videos.length === 0) {
    if (!module.videoSearchUrl) return null;
    return (
      <p className="small">
        <a href={module.videoSearchUrl} target="_blank" rel="noopener noreferrer">
          Find videos for this module on YouTube
        </a>
      </p>
    );
  }
  return (
    <ul className="videos" aria-label="Videos for this module">
      {module.videos.map((v) => (
        <li key={v.videoId}>
          <a href={`https://www.youtube.com/watch?v=${encodeURIComponent(v.videoId)}`} target="_blank" rel="noopener noreferrer">
            {v.thumbnailUrl && <img src={v.thumbnailUrl} alt="" width={160} height={90} loading="lazy" />}
            <span className="video-title">{v.title}</span>
          </a>
          {v.channelTitle && <span className="muted small"> {v.channelTitle}</span>}
        </li>
      ))}
    </ul>
  );
}
