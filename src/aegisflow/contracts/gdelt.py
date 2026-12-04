"""External boundary contract and canonical mapper for GDELT DOC 2.0 article feeds."""

from datetime import UTC, datetime
from hashlib import sha256

from pydantic import BaseModel, ConfigDict, Field

from aegisflow.contracts.base import (
    CanonicalDisruptionEvent,
    DisruptionCategory,
    EventSource,
)

HIGH_RISK_TERMS = ("closure", "blockade", "shutdown", "cyberattack", "ransomware", "explosion")
MEDIUM_RISK_TERMS = ("strike", "disruption", "congestion", "delay", "sanction", "shortage")


class GDELTArticleContract(BaseModel):
    """Boundary contract for one article returned by GDELT DOC 2.0 ArtList JSON mode."""

    model_config = ConfigDict(extra="ignore")

    url: str = Field(min_length=1, max_length=2000)
    title: str = Field(min_length=1, max_length=1000)
    seendate: str = Field(pattern=r"^\d{8}T\d{6}Z$")
    domain: str = Field(default="unknown", max_length=255)
    language: str = Field(default="unknown", max_length=64)
    sourcecountry: str = Field(default="unknown", max_length=128)

    @staticmethod
    def _compute_severity(title: str) -> int:
        """Deterministic FinOps pre-filter scoring severity from headline keywords."""
        lowered = title.lower()
        if any(term in lowered for term in HIGH_RISK_TERMS):
            return 4
        if any(term in lowered for term in MEDIUM_RISK_TERMS):
            return 3
        return 2

    def to_canonical(self) -> CanonicalDisruptionEvent:
        """Convert validated GDELT news article into a CanonicalDisruptionEvent."""
        occurred_at = datetime.strptime(self.seendate, "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC)
        url_digest = sha256(self.url.encode("utf-8")).hexdigest()[:16]
        event_id = f"gdelt_{url_digest}"
        idem_key = CanonicalDisruptionEvent.build_idempotency_key(
            source=EventSource.GDELT_NEWS,
            event_id=event_id,
            revision_token=self.seendate,
        )

        return CanonicalDisruptionEvent(
            event_id=event_id,
            idempotency_key=idem_key,
            source=EventSource.GDELT_NEWS,
            category=DisruptionCategory.GEOPOLITICAL,
            severity=self._compute_severity(self.title),
            title=self.title[:500],
            occurred_at=occurred_at,
            attributes={
                "article_url": self.url,
                "publisher_domain": self.domain,
                "language": self.language,
                "source_country": self.sourcecountry,
                "seen_date_raw": self.seendate,
            },
        )
