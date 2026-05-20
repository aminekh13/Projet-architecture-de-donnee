"""Scraper BBC News - anglais, sitemap RSS."""
from __future__ import annotations

import feedparser
from bs4 import BeautifulSoup

from base_scraper import BaseScraper, Article


class BBCScraper(BaseScraper):
    source_name = "bbc"
    base_url = "https://www.bbc.com/"
    rss_feeds = [
        "https://feeds.bbci.co.uk/news/world/rss.xml",
        "https://feeds.bbci.co.uk/news/business/rss.xml",
        "https://feeds.bbci.co.uk/news/technology/rss.xml",
    ]

    def fetch_article_urls(self, limit: int = 30) -> list[str]:
        urls: list[str] = []
        for feed in self.rss_feeds:
            parsed = feedparser.parse(feed)
            urls.extend(entry.link for entry in parsed.entries)
            if len(urls) >= limit:
                break
        # dédup en gardant l'ordre
        seen, out = set(), []
        for u in urls:
            if u not in seen:
                seen.add(u); out.append(u)
        return out[:limit]

    def parse_article(self, html: str, url: str) -> Article | None:
        soup = BeautifulSoup(html, "lxml")

        title = soup.select_one("h1")
        # BBC met le contenu dans des <div data-component="text-block">
        blocks = soup.select('[data-component="text-block"], article p')
        content = " ".join(self.clean_text(b) for b in blocks)

        time_tag = soup.select_one("time")
        published_at = time_tag.get("datetime") if time_tag else None

        # catégorie = première section du path
        path = url.replace("https://www.bbc.com/", "").split("/")
        category = path[0] if path else None

        author_tag = soup.select_one('[data-component="byline-block"]')

        return Article(
            url=url,
            title=self.clean_text(title),
            source=self.source_name,
            scraped_at=self.now_iso(),
            published_at=published_at,
            author=self.clean_text(author_tag) or None,
            category=category,
            content=content or None,
            raw_html=html,
        )
