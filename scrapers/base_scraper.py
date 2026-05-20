"""
Base scraper - définit l'interface commune et le modèle d'article.
Chaque site hérite et implémente fetch_article_urls() + parse_article().
"""
from __future__ import annotations

import hashlib
import logging
from abc import ABC, abstractmethod
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from typing import Iterable

import requests
from bs4 import BeautifulSoup
from tenacity import retry, stop_after_attempt, wait_exponential

logger = logging.getLogger(__name__)

USER_AGENT = (
    "Mozilla/5.0 (compatible; EMSI-IADATA-Bot/1.0; "
    "+https://emsi.ma; academic-research)"
)


@dataclass
class Article:
    """Schéma canonique d'un article (utilisé partout dans le pipeline)."""
    url: str
    title: str
    source: str
    scraped_at: str                           # ISO 8601 UTC
    published_at: str | None = None
    author: str | None = None
    category: str | None = None
    content: str | None = None
    language: str | None = None               # rempli au Silver
    tags: list[str] = field(default_factory=list)
    raw_html: str | None = None               # gardé en bronze, pas en silver
    article_id: str = ""                      # hash sha1 de l'url

    def __post_init__(self):
        if not self.article_id:
            self.article_id = hashlib.sha1(self.url.encode("utf-8")).hexdigest()

    def to_dict(self) -> dict:
        return asdict(self)


class BaseScraper(ABC):
    """Squelette commun : fetch URLs → pour chacune, parse → yield Article."""

    source_name: str = "unknown"
    base_url: str = ""

    def __init__(self, timeout: int = 15):
        self.timeout = timeout
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": USER_AGENT})

    @retry(stop=stop_after_attempt(3), wait=wait_exponential(min=1, max=10))
    def _get(self, url: str) -> str:
        r = self.session.get(url, timeout=self.timeout)
        r.raise_for_status()
        r.encoding = r.apparent_encoding or "utf-8"
        return r.text

    @abstractmethod
    def fetch_article_urls(self, limit: int = 30) -> list[str]:
        """Retourne la liste d'URLs d'articles à scraper depuis la page d'accueil/sitemap."""
        ...

    @abstractmethod
    def parse_article(self, html: str, url: str) -> Article | None:
        """Extrait un Article depuis le HTML d'une page d'article."""
        ...

    def run(self, limit: int = 30) -> Iterable[Article]:
        """Pipeline principal : fetch URLs → scrape chacun → yield."""
        urls = self.fetch_article_urls(limit=limit)
        logger.info("[%s] %d URLs trouvées", self.source_name, len(urls))
        for url in urls:
            try:
                html = self._get(url)
                art = self.parse_article(html, url)
                if art and art.title and art.content:
                    yield art
                else:
                    logger.warning("[%s] article incomplet : %s", self.source_name, url)
            except Exception as e:
                logger.error("[%s] échec %s : %s", self.source_name, url, e)

    # ---------- helpers réutilisables ----------
    @staticmethod
    def clean_text(node) -> str:
        if node is None:
            return ""
        return " ".join(node.get_text(separator=" ", strip=True).split())

    @staticmethod
    def now_iso() -> str:
        return datetime.now(timezone.utc).isoformat()
