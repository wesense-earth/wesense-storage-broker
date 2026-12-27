import asyncio
from unittest.mock import MagicMock

import pytest

from wesense_gateway.storage.clickhouse import CLICKHOUSE_COLUMNS, AsyncClickHouseWriter


def writer(config, *answers):
    w = AsyncClickHouseWriter(config)
    w._client = MagicMock()
    w._client.query.side_effect = [MagicMock(result_rows=[(c, "String") for c in cols]) for cols in answers]
    return w


def test_waits_for_migrations_still_being_applied(config):
    w = writer(config, CLICKHOUSE_COLUMNS[:-1], CLICKHOUSE_COLUMNS)
    asyncio.run(w._wait_for_schema(attempts=2, delay=0))


def test_refuses_an_old_database_and_says_what_to_do(config):
    w = writer(config, CLICKHOUSE_COLUMNS[:-1], CLICKHOUSE_COLUMNS[:-1])
    with pytest.raises(RuntimeError, match=f"{CLICKHOUSE_COLUMNS[-1]}.*git pull"):
        asyncio.run(w._wait_for_schema(attempts=2, delay=0))
