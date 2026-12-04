"""S3-compatible object storage configuration and idempotent bucket provisioning for RustFS."""

import os
from dataclasses import dataclass
from typing import Any

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

DEFAULT_S3_BUCKET = "aegisflow-lakehouse"


@dataclass(frozen=True)
class ObjectStorageConfig:
    """Connection settings for S3-compatible object storage (RustFS locally, AWS S3 in prod)."""

    endpoint_url: str
    access_key: str
    secret_key: str
    bucket_name: str
    region: str = "us-east-1"

    @classmethod
    def from_env(cls) -> "ObjectStorageConfig":
        """Load S3 settings from environment variables with local Docker dev defaults."""
        return cls(
            endpoint_url=os.getenv("AEGISFLOW_S3_ENDPOINT", "http://localhost:9000"),
            access_key=os.getenv("AEGISFLOW_S3_ACCESS_KEY", "aegisflow_dev_key"),
            secret_key=os.getenv("AEGISFLOW_S3_SECRET_KEY", "aegisflow_dev_secret_2026"),
            bucket_name=os.getenv("AEGISFLOW_S3_BUCKET", DEFAULT_S3_BUCKET),
            region=os.getenv("AEGISFLOW_S3_REGION", "us-east-1"),
        )

    def bronze_disruptions_uri(self) -> str:
        """Return s3a:// URI for the Bronze canonical disruptions Delta table."""
        return f"s3a://{self.bucket_name}/bronze/disruptions"

    def bronze_checkpoint_uri(self) -> str:
        """Return s3a:// URI for Spark Structured Streaming Bronze offset checkpoints."""
        return f"s3a://{self.bucket_name}/checkpoints/bronze_disruptions"

    def silver_disruptions_uri(self) -> str:
        """Return s3a:// URI for the deduplicated, H3-indexed Silver Delta table."""
        return f"s3a://{self.bucket_name}/silver/disruptions"

    def silver_quarantine_uri(self) -> str:
        """Return s3a:// URI for malformed Bronze rows routed to Silver quarantine."""
        return f"s3a://{self.bucket_name}/silver/quarantine"

    def silver_checkpoint_uri(self) -> str:
        """Return s3a:// URI for Silver Structured Streaming checkpoints."""
        return f"s3a://{self.bucket_name}/checkpoints/silver_disruptions"

    def silver_suppliers_uri(self) -> str:
        """Return s3a:// URI for H3-indexed Tier-1 enterprise supplier master data."""
        return f"s3a://{self.bucket_name}/silver/enterprise_suppliers"

    def silver_shipments_uri(self) -> str:
        """Return s3a:// URI for H3-indexed active freight shipment telemetry."""
        return f"s3a://{self.bucket_name}/silver/enterprise_shipments"

    def gold_shipment_exposure_uri(self) -> str:
        """Return s3a:// URI for Gold shipment-level blast-radius exposure mart."""
        return f"s3a://{self.bucket_name}/gold/shipment_exposure"

    def gold_cyber_exposure_uri(self) -> str:
        """Return s3a:// URI for Gold supplier CISA KEV cyber exposure mart."""
        return f"s3a://{self.bucket_name}/gold/cyber_exposure"

    def gold_hub_risk_uri(self) -> str:
        """Return s3a:// URI for Gold global chokepoint composite risk scorecard."""
        return f"s3a://{self.bucket_name}/gold/hub_risk_scores"


def create_s3_client(config: ObjectStorageConfig) -> Any:
    """Build a boto3 S3 client configured with path-style addressing for RustFS."""
    return boto3.client(
        "s3",
        endpoint_url=config.endpoint_url,
        aws_access_key_id=config.access_key,
        aws_secret_access_key=config.secret_key,
        region_name=config.region,
        config=Config(s3={"addressing_style": "path"}),
    )


def ensure_bucket_exists(
    config: ObjectStorageConfig | None = None,
    *,
    s3_client: Any = None,
) -> bool:
    """Idempotently create the Lakehouse bucket; returns True if newly created."""
    cfg = config or ObjectStorageConfig.from_env()
    client = s3_client or create_s3_client(cfg)

    try:
        client.head_bucket(Bucket=cfg.bucket_name)
        return False
    except ClientError as exc:
        error_code = str(exc.response.get("Error", {}).get("Code", ""))
        if error_code in ("404", "NoSuchBucket", "NotFound"):
            client.create_bucket(Bucket=cfg.bucket_name)
            return True
        raise


if __name__ == "__main__":
    cfg = ObjectStorageConfig.from_env()
    created = ensure_bucket_exists(cfg)
    print(f"Bucket '{cfg.bucket_name}' ready at {cfg.endpoint_url} (newly_created={created})")
