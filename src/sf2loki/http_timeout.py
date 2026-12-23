"""The timeouts shared by every long-lived or bulk HTTP client."""

from __future__ import annotations

import httpx

# httpx defaults to 5s for everything, which makes large Loki pushes, large
# EventLogFile blobs and slow Salesforce responses churn as transport errors.
HTTP_TIMEOUT = httpx.Timeout(connect=10.0, read=30.0, write=30.0, pool=30.0)
