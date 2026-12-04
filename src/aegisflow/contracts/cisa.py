"""External boundary contract and canonical mapper for CISA KEV cyber advisories."""

from datetime import UTC, date, datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from aegisflow.contracts.base import (
    CanonicalDisruptionEvent,
    DisruptionCategory,
    EventSource,
)


class CISAVulnerabilityContract(BaseModel):
    """Boundary contract for one vulnerability entry in CISA's live KEV JSON feed."""

    model_config = ConfigDict(extra="ignore")

    cveID: str = Field(pattern=r"^CVE-\d{4}-\d{4,19}$")
    vendorProject: str = Field(min_length=1, max_length=200)
    product: str = Field(min_length=1, max_length=200)
    vulnerabilityName: str = Field(min_length=1, max_length=500)
    dateAdded: date
    shortDescription: str = Field(min_length=1, max_length=4000)
    requiredAction: str = Field(min_length=1, max_length=2000)
    dueDate: date
    knownRansomwareCampaignUse: Literal["Known", "Unknown"] = "Unknown"
    forensicTriage: Literal["Yes", "No"] | None = None
    cwes: list[str] = Field(default_factory=list)
    notes: str = Field(default="")

    def _compute_severity(self) -> int:
        """Escalate severity when ransomware or mandatory forensic triage is flagged."""
        if self.knownRansomwareCampaignUse == "Known" and self.forensicTriage == "Yes":
            return 5
        if self.knownRansomwareCampaignUse == "Known" or self.forensicTriage == "Yes":
            return 4
        return 3  # Active in-the-wild exploitation is always at least severity 3

    def to_canonical(self, catalog_version: str) -> CanonicalDisruptionEvent:
        """Convert CISA KEV entry into a non-geospatial CanonicalDisruptionEvent."""
        occurred_at = datetime(
            self.dateAdded.year, self.dateAdded.month, self.dateAdded.day, tzinfo=UTC
        )
        # Revision token tracks ransomware/triage/due-date changes on existing CVEs
        revision_token = (
            f"{self.dueDate.isoformat()}:{self.knownRansomwareCampaignUse}:{self.forensicTriage}"
        )
        idem_key = CanonicalDisruptionEvent.build_idempotency_key(
            source=EventSource.CISA_KEV,
            event_id=self.cveID,
            revision_token=revision_token,
        )

        return CanonicalDisruptionEvent(
            event_id=self.cveID,
            idempotency_key=idem_key,
            source=EventSource.CISA_KEV,
            category=DisruptionCategory.CYBER,
            severity=self._compute_severity(),
            title=f"{self.vendorProject} {self.product}: {self.vulnerabilityName}"[:500],
            occurred_at=occurred_at,
            latitude=None,
            longitude=None,
            attributes={
                "vendor": self.vendorProject,
                "product": self.product,
                "due_date": self.dueDate.isoformat(),
                "ransomware_use": self.knownRansomwareCampaignUse,
                "forensic_triage": self.forensicTriage,
                "cwes": self.cwes,
                "required_action": self.requiredAction,
                "short_description": self.shortDescription,
                "catalog_version": catalog_version,
            },
        )
