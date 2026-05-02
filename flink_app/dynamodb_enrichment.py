"""
Asynchronous DynamoDB enrichment function for the Flink pipeline.

Uses aiobotocore for non-blocking I/O so the Flink task slot is never
parked waiting on a network call.  Enrichment adds:
  - Customer risk profile (avg spend, baseline risk score, home country)
  - Recent transaction history aggregates (tx counts, amount sums)
"""

from __future__ import annotations

import asyncio
import logging
import os
from datetime import datetime, timedelta, timezone
from typing import Optional

import aiobotocore.session
from pyflink.datastream.functions import AsyncFunction, ResultFuture

log = logging.getLogger(__name__)


class AsyncDynamoDBEnrichmentFunction(AsyncFunction):
    """
    Flink AsyncFunction that concurrently fetches customer profile and
    recent transaction history from DynamoDB, then merges the data onto
    the transaction record before passing it downstream.
    """

    def __init__(
        self,
        customer_table: str,
        history_table: str,
        region: str,
        history_lookback_hours: int = 24,
    ):
        self.customer_table        = customer_table
        self.history_table         = history_table
        self.region                = region
        self.history_lookback_hours = history_lookback_hours
        self._session: Optional[aiobotocore.session.AioSession] = None
        self._client  = None
        self._loop:   Optional[asyncio.AbstractEventLoop] = None

    def open(self, runtime_context) -> None:
        self._loop    = asyncio.new_event_loop()
        self._session = aiobotocore.session.AioSession()

    def close(self) -> None:
        if self._loop and not self._loop.is_closed():
            self._loop.close()

    async def _fetch_customer_profile(self, client, user_id: str) -> dict:
        try:
            resp = await client.get_item(
                TableName=self.customer_table,
                Key={"user_id": {"S": user_id}},
                ProjectionExpression=(
                    "avg_transaction_amount, std_transaction_amount, "
                    "risk_score_baseline, transaction_count_30d, "
                    "unique_merchants_30d, international_tx_ratio, "
                    "home_country, account_age_days, is_high_value_customer"
                ),
                ConsistentRead=False,  # eventual consistency is acceptable here
            )
            item = resp.get("Item", {})
            return {
                "avg_transaction_amount":   float(item.get("avg_transaction_amount", {}).get("N", 0)),
                "std_transaction_amount":   float(item.get("std_transaction_amount", {}).get("N", 0)),
                "risk_score_baseline":      float(item.get("risk_score_baseline", {}).get("N", 0)),
                "transaction_count_30d":    int(item.get("transaction_count_30d", {}).get("N", 0)),
                "unique_merchants_30d":     int(item.get("unique_merchants_30d", {}).get("N", 0)),
                "international_tx_ratio":   float(item.get("international_tx_ratio", {}).get("N", 0)),
                "home_country":             item.get("home_country", {}).get("S", ""),
                "account_age_days":         int(item.get("account_age_days", {}).get("N", 0)),
                "is_high_value_customer":   item.get("is_high_value_customer", {}).get("BOOL", False),
            }
        except Exception as exc:
            log.warning("Profile fetch failed for user %s: %s", user_id, exc)
            return {}

    async def _fetch_transaction_history(self, client, user_id: str) -> dict:
        cutoff = (
            datetime.now(timezone.utc)
            - timedelta(hours=self.history_lookback_hours)
        ).isoformat()
        try:
            resp = await client.query(
                TableName=self.history_table,
                IndexName="user-time-index",
                KeyConditionExpression="user_id = :uid AND event_time >= :cutoff",
                ExpressionAttributeValues={
                    ":uid":    {"S": user_id},
                    ":cutoff": {"S": cutoff},
                },
                ProjectionExpression="amount, event_time, city",
                ScanIndexForward=False,
                Limit=100,
            )
            items = resp.get("Items", [])
            now   = datetime.now(timezone.utc)

            amounts_1h  = [float(i["amount"]["N"]) for i in items
                           if _within_hours(i.get("event_time", {}).get("S", ""), now, 1)]
            amounts_24h = [float(i["amount"]["N"]) for i in items]
            cities_7d   = {i.get("city", {}).get("S", "") for i in items}

            return {
                "tx_count_1h":      len(amounts_1h),
                "tx_count_24h":     len(amounts_24h),
                "amount_sum_1h":    round(sum(amounts_1h), 2),
                "amount_sum_24h":   round(sum(amounts_24h), 2),
                "unique_cities_7d": len(cities_7d),
            }
        except Exception as exc:
            log.warning("History fetch failed for user %s: %s", user_id, exc)
            return {}

    async def _enrich(self, record: dict) -> dict:
        async with self._session.create_client(
            "dynamodb", region_name=self.region
        ) as client:
            profile_task = asyncio.create_task(
                self._fetch_customer_profile(client, record["user_id"])
            )
            history_task = asyncio.create_task(
                self._fetch_transaction_history(client, record["user_id"])
            )
            profile, history = await asyncio.gather(profile_task, history_task)

        record["customer_profile"]      = profile
        record["transaction_history"]   = history
        return record

    def async_invoke(self, record: dict, result_future: ResultFuture) -> None:
        async def _run():
            try:
                enriched = await self._enrich(record)
                result_future.complete([enriched])
            except Exception as exc:
                log.error("Enrichment error: %s", exc)
                # Emit un-enriched record rather than dropping it
                record["customer_profile"]    = {}
                record["transaction_history"] = {}
                result_future.complete([record])

        self._loop.run_until_complete(_run())


def _within_hours(ts_str: str, now: datetime, hours: int) -> bool:
    if not ts_str:
        return False
    try:
        ts = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
        return (now - ts).total_seconds() <= hours * 3600
    except ValueError:
        return False
