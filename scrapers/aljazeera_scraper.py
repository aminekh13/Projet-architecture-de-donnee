"""Scraper Al Jazeera English."""
from __future__ import annotations

from urllib.parse import urljoin
from bs4 import BeautifulSoup

from base_scraper import BaseScraper, Article


class AlJazeeraScraper(BaseScraper):
    source_name = "aljazeera"
    base_url = "https://www.aljazeera.com/"

    def fetch_article_urls(self, limit: int = 30) -> list[str]:
        html = self._get(self.base_url)
        soup = BeautifulSoup(html, "lxml")
        urls = set()
        for a in soup.select("a[href]"):
            href = a["href"]
            if not href or href.startswith("#"):
                continue
            full = urljoin(self.base_url, href)
            # articles AJ : path contient /news/, /opinions/, /features/...
            if any(seg in full for seg in ("/news/", "/features/", "/opinions/")):
                if full.endswith("/") or full.count("/") >= 5:
                    urls.add(full.rstrip("/"))
            if len(urls) >= limit:
                break
        return list(urls)[:limit]

    def parse_article(self, html: str, url: str) -> Article | None:
        soup = BeautifulSoup(html, "lxml")

        title = soup.select_one("h1")
        content_node = soup.select_one(".wysiwyg, article")
        date_node = soup.select_one('[data-testid="dateCreated"], time')
        author_node = soup.select_one(".article-author-name, .author-name")

        # catégorie = 1er segment de path
        path = url.replace("https://www.aljazeera.com/", "").split("/")
        category = path[0] if path else None

        return Article(
            url=url,
            title=self.clean_text(title),
            source=self.source_name,
            scraped_at=self.now_iso(),
            published_at=(date_node.get("datetime") if date_node and date_node.has_attr("datetime")
                          else self.clean_text(date_node) or None),
            author=self.clean_text(author_node) or None,
            category=category,
            content=self.clean_text(content_node) or None,
            raw_html=html,
        )
