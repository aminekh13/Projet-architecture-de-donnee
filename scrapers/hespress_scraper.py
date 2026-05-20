"""Scraper Hespress.com - français/arabe, articles marocains."""
from __future__ import annotations

from urllib.parse import urljoin
from bs4 import BeautifulSoup

from base_scraper import BaseScraper, Article


class HespressScraper(BaseScraper):
    source_name = "hespress"
    base_url = "https://fr.hespress.com/"

    def fetch_article_urls(self, limit: int = 30) -> list[str]:
        html = self._get(self.base_url)
        soup = BeautifulSoup(html, "lxml")
        urls = set()
        # liens d'articles : <a href="/<category>/.../...html">
        for a in soup.select("a[href]"):
            href = a["href"]
            if not href:
                continue
            full = urljoin(self.base_url, href)
            if "fr.hespress.com" in full and full.endswith(".html"):
                urls.add(full)
            if len(urls) >= limit:
                break
        return list(urls)[:limit]

    def parse_article(self, html: str, url: str) -> Article | None:
        soup = BeautifulSoup(html, "lxml")

        title = soup.select_one("h1.post-title, h1.entry-title, h1")
        author = soup.select_one(".author a, .post-author, span.author")
        date = soup.select_one("time, .date-post, .post-date")
        category = soup.select_one(".cat-link, .post-cat, a[rel='category']")
        content_node = (
            soup.select_one(".article-content")
            or soup.select_one(".post-content")
            or soup.select_one("article")
        )

        return Article(
            url=url,
            title=self.clean_text(title),
            source=self.source_name,
            scraped_at=self.now_iso(),
            published_at=(date.get("datetime") if date and date.has_attr("datetime")
                          else self.clean_text(date) or None),
            author=self.clean_text(author) or None,
            category=self.clean_text(category) or None,
            content=self.clean_text(content_node) or None,
            raw_html=html,
        )
