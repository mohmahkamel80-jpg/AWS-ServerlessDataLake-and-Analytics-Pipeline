#!/usr/bin/env python3
"""Generate realistic retail order events and send them to Kinesis Data Firehose.

Examples
  # print 5 sample records, no AWS needed
  python3 scripts/generate_orders.py --count 5 --dry-run

  # send 5,000 orders spread over the last 14 days (10% of them deliberately broken)
  python3 scripts/generate_orders.py --stream retail-lake-orders --count 5000 --days 14 --bad-rate 0.1

  # write the records to a file instead of sending them
  python3 scripts/generate_orders.py --count 1000 --output orders.jsonl

Every record is one JSON object followed by a newline, which is what Glue's JSON reader and Athena expect
(Firehose does not add delimiters between records itself).
"""
import argparse
import json
import random
import sys
import uuid
from datetime import datetime, timedelta, timezone

PRODUCTS = [
    # product_id, name, category, unit price
    ("P-1001", "Wireless Earbuds", "electronics", 59.90),
    ("P-1002", "Smart Watch", "electronics", 149.00),
    ("P-1003", "Bluetooth Speaker", "electronics", 39.50),
    ("P-2001", "Running Shoes", "apparel", 84.99),
    ("P-2002", "Rain Jacket", "apparel", 64.00),
    ("P-2003", "Cotton T-Shirt", "apparel", 14.50),
    ("P-3001", "Espresso Machine", "home", 219.00),
    ("P-3002", "Non-stick Pan Set", "home", 49.90),
    ("P-3003", "Scented Candle", "home", 9.99),
    ("P-4001", "Organic Coffee Beans 1kg", "grocery", 18.75),
    ("P-4002", "Olive Oil 1L", "grocery", 11.20),
    ("P-4003", "Dark Chocolate Box", "grocery", 7.80),
]
STORES = {"US": ["S-NYC01", "S-LAX02"], "GB": ["S-LON01"], "DE": ["S-BER01"], "FR": ["S-PAR01"], "EG": ["S-CAI01"]}
COUNTRY_WEIGHTS = [("US", 35), ("GB", 20), ("DE", 15), ("FR", 15), ("EG", 15)]
CHANNELS = [("web", 50), ("store", 30), ("mobile", 20)]
PAYMENTS = [("card", 65), ("paypal", 15), ("cash", 10), ("gift_card", 10)]
STATUSES = [("completed", 90), ("cancelled", 6), ("refunded", 4)]

# Ways to break a record, to show the validation and quarantine path of the ETL job
BREAKAGES = ["missing_order_id", "negative_quantity", "bad_channel", "bad_timestamp", "discount_too_high", "text_quantity"]


def _pick(rng, weighted):
    values, weights = zip(*weighted)
    return rng.choices(values, weights=weights, k=1)[0]


def _format_ts(moment):
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def make_order(rng, now, days):
    """One valid order event."""
    product_id, product_name, category, price = rng.choice(PRODUCTS)
    country = _pick(rng, COUNTRY_WEIGHTS)
    channel = _pick(rng, CHANNELS)
    quantity = rng.choices([1, 2, 3, 4], weights=[60, 25, 10, 5], k=1)[0]
    unit_price = round(price * rng.uniform(0.95, 1.05), 2)
    discount = 0.0
    if rng.random() < 0.3:
        discount = round(quantity * unit_price * rng.choice([0.05, 0.10, 0.15, 0.20]), 2)
    moment = now - timedelta(seconds=rng.randint(0, int(days * 86400)))
    return {
        "order_id": f"ORD-{uuid.UUID(int=rng.getrandbits(128), version=4)}",
        "customer_id": f"C-{rng.randint(1, 800):05d}",
        "store_id": rng.choice(STORES[country]) if channel == "store" else "ONLINE",
        "channel": channel,
        "product_id": product_id,
        "product_name": product_name,
        "category": category,
        "quantity": quantity,
        "unit_price": unit_price,
        "discount": discount,
        "payment_method": _pick(rng, PAYMENTS),
        "country": country,
        "status": _pick(rng, STATUSES),
        "order_timestamp": _format_ts(moment),
    }


def break_order(rng, order):
    """Return a copy of the order with one defect."""
    broken = dict(order)
    kind = rng.choice(BREAKAGES)
    if kind == "missing_order_id":
        broken["order_id"] = ""
    elif kind == "negative_quantity":
        broken["quantity"] = -abs(broken["quantity"])
    elif kind == "bad_channel":
        broken["channel"] = "fax"
    elif kind == "bad_timestamp":
        broken["order_timestamp"] = "yesterday-ish"
    elif kind == "discount_too_high":
        broken["discount"] = round(broken["quantity"] * broken["unit_price"] * 2, 2)
    elif kind == "text_quantity":
        broken["quantity"] = "two"
    return broken


def generate_orders(count, seed=None, days=7, now=None, bad_rate=0.0, duplicate_rate=0.0):
    """Return a list of order dicts. A fixed seed gives the same orders every time (timestamps are relative to `now`)."""
    rng = random.Random(seed)
    now = now or datetime.now(timezone.utc)
    orders = []
    for _ in range(count):
        order = make_order(rng, now, days)
        if rng.random() < bad_rate:
            order = break_order(rng, order)
        orders.append(order)
        if orders and rng.random() < duplicate_rate:  # at-least-once delivery can repeat a record
            orders.append(dict(order))
    return orders


def to_lines(orders):
    return [json.dumps(order, separators=(",", ":"), sort_keys=True) + "\n" for order in orders]


def batches(lines, max_records=500, max_bytes=4 * 1024 * 1024):
    """Split into PutRecordBatch-sized groups (500 records or 4 MiB per call)."""
    batch, size = [], 0
    for line in lines:
        data = line.encode("utf-8")
        if batch and (len(batch) >= max_records or size + len(data) > max_bytes):
            yield batch
            batch, size = [], 0
        batch.append(data)
        size += len(data)
    if batch:
        yield batch


def send(stream, region, lines):
    import boto3  # imported here so --dry-run and --output work without boto3

    client = boto3.client("firehose", region_name=region)
    sent = 0
    for batch in batches(lines):
        records = [{"Data": data} for data in batch]
        for attempt in range(5):
            response = client.put_record_batch(DeliveryStreamName=stream, Records=records)
            failed = response["FailedPutCount"]
            if not failed:
                break
            # retry only the records that were rejected (for example when throttled)
            records = [r for r, result in zip(records, response["RequestResponses"]) if "ErrorCode" in result]
        else:
            raise RuntimeError(f"{len(records)} records still failing after 5 attempts")
        sent += len(batch)
        print(f"  sent {sent}/{len(lines)}", flush=True)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--stream", help="Firehose delivery stream name (stack output FirehoseStreamName)")
    parser.add_argument("--region", help="AWS region (defaults to your configured region)")
    parser.add_argument("--count", type=int, default=1000, help="number of orders to generate (default 1000)")
    parser.add_argument("--days", type=float, default=7, help="spread order timestamps over the last N days (default 7)")
    parser.add_argument("--seed", type=int, help="random seed for repeatable data")
    parser.add_argument("--bad-rate", type=float, default=0.0, help="fraction of records to break on purpose (0-1)")
    parser.add_argument("--duplicate-rate", type=float, default=0.0, help="fraction of records to send twice (0-1)")
    parser.add_argument("--dry-run", action="store_true", help="print the records instead of sending them")
    parser.add_argument("--output", help="write the records to this file instead of sending them")
    args = parser.parse_args(argv)
    if args.count < 1:
        parser.error("--count must be at least 1")
    for name in ("bad_rate", "duplicate_rate"):
        if not 0 <= getattr(args, name) <= 1:
            parser.error(f"--{name.replace('_', '-')} must be between 0 and 1")
    if not (args.dry_run or args.output or args.stream):
        parser.error("give --stream, or use --dry-run / --output")
    return args


def main(argv=None):
    args = parse_args(argv)
    orders = generate_orders(args.count, args.seed, args.days, bad_rate=args.bad_rate, duplicate_rate=args.duplicate_rate)
    lines = to_lines(orders)
    if args.dry_run:
        sys.stdout.writelines(lines)
    elif args.output:
        with open(args.output, "w", encoding="utf-8") as handle:
            handle.writelines(lines)
        print(f"Wrote {len(lines)} records to {args.output}")
    else:
        print(f"Sending {len(lines)} records to {args.stream}...")
        send(args.stream, args.region, lines)
        print("Done. Firehose delivers to S3 after the buffer interval (60 s by default).")


if __name__ == "__main__":
    main()
