"""Reading signed rows straight from the database, for the maintenance scripts."""

import base64
from datetime import timezone

import clickhouse_connect
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from wesense_ingester.pipeline import build_canonical, canonical_to_json

from wesense_gateway.config import GatewayConfig


def connect(config: GatewayConfig):
    kwargs = dict(
        host=config.clickhouse_host,
        port=8443 if config.tls_enabled else config.clickhouse_port,
        username=config.clickhouse_user,
        password=config.clickhouse_password,
        database=config.clickhouse_database,
        # No shared session: the reader streams while the writer inserts, and
        # ClickHouse refuses concurrent use of one session (code 373).
        autogenerate_session_id=False,
    )
    if config.tls_enabled:
        kwargs["secure"] = True
        if config.tls_ca_certfile:
            kwargs["verify"] = True
            kwargs["ca_cert"] = config.tls_ca_certfile
        else:
            kwargs["verify"] = False
    return clickhouse_connect.get_client(**kwargs)


def as_utc(ts):
    """
    Mark a timestamp read from ClickHouse as UTC.

    The client returns UTC values without a time zone and, on insert, reads such
    values as local time. Writing one back unmarked moves the row by the
    container's UTC offset (12 or 13 hours in New Zealand).
    """
    return ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts


def verifies(row: dict, overrides: dict | None = None) -> bool:
    src = dict(row)
    if overrides:
        src.update(overrides)
    ts = row["timestamp"]
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    src["timestamp"] = int(ts.timestamp())
    src["sensor_transport"] = row.get("transport_type", "")
    try:
        payload = canonical_to_json(
            build_canonical(src, version=int(row.get("signing_payload_version") or 1))
        )
        key = Ed25519PublicKey.from_public_bytes(base64.b64decode(row["public_key"]))
        key.verify(bytes.fromhex(row["signature"]), payload)
        return True
    except Exception:
        return False
