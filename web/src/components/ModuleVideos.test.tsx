import { render, screen } from "@testing-library/react";
import { ModuleVideos } from "./ModuleVideos";

describe("ModuleVideos", () => {
  it("links each cached video", () => {
    render(
      <ModuleVideos
        module={{
          videoSearchUrl: "https://www.youtube.com/results?search_query=kafka",
          videos: [
            { videoId: "abc", title: "Kafka in 5 minutes", channelTitle: "Chan", thumbnailUrl: "https://i.ytimg.com/vi/abc/mqdefault.jpg" },
            { videoId: "def", title: "Consumer groups", channelTitle: "", thumbnailUrl: null },
          ],
        }}
      />,
    );
    expect(screen.getByRole("link", { name: /Kafka in 5 minutes/ })).toHaveAttribute("href", "https://www.youtube.com/watch?v=abc");
    expect(screen.getByRole("link", { name: /Consumer groups/ })).toHaveAttribute("href", "https://www.youtube.com/watch?v=def");
    expect(screen.queryByText(/Find videos/)).toBeNull();
  });

  it("falls back to a YouTube search link when there are no videos", () => {
    render(<ModuleVideos module={{ videoSearchUrl: "https://www.youtube.com/results?search_query=kafka", videos: [] }} />);
    expect(screen.getByRole("link", { name: /Find videos for this module/ })).toHaveAttribute(
      "href",
      "https://www.youtube.com/results?search_query=kafka",
    );
  });

  it("renders nothing without a query", () => {
    const { container } = render(<ModuleVideos module={{ videoSearchUrl: null, videos: [] }} />);
    expect(container).toBeEmptyDOMElement();
  });
});
