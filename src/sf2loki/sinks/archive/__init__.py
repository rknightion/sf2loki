"""Optional S3 retention sink. Importing it does not require the S3 extra."""

from __future__ import annotations

from typing import TYPE_CHECKING

from sf2loki.sinks.archive.s3_archive import S3ArchiveSink

if TYPE_CHECKING:
    from sf2loki.config import ArchiveConfig
    from sf2loki.obs.metrics import ArchiveMetrics
    from sf2loki.sinks.archive.s3_archive import ClientFactory


def build_archive(
    cfg: ArchiveConfig,
    *,
    metrics: ArchiveMetrics | None = None,
    client_factory: ClientFactory | None = None,
) -> S3ArchiveSink:
    """Build the configured archive without connecting or importing the SDK."""
    return S3ArchiveSink(
        bucket=cfg.bucket,
        prefix=cfg.prefix,
        region=cfg.region,
        endpoint_url=cfg.endpoint_url,
        compression=cfg.compression,
        object_lock_mode=cfg.object_lock_mode,
        retain_for=cfg.retain_for,
        metrics=metrics,
        retry_failed_writes=cfg.on_error == "retry",
        client_factory=client_factory,
    )
