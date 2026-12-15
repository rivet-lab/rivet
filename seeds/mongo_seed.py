#!/usr/bin/env python3
"""The one MongoDB seed: the fixture collections loaded by pymongo and read back, and the stand tier's Extended-JSON stream for `mongoimport` (ADR-0043 H7)."""
import datetime
import os
import sys

URI = os.environ.get("RIVET_MONGO_URI", "mongodb://127.0.0.1:27017/rivet")
DB = "rivet"
PRODUCTS = ["widget", "gadget", "sprocket", "cog", "bearing", "gasket"]
FIXTURE_STATUSES = ["pending", "shipped", "delivered", "cancelled"]
STAND_STATUSES = ["new", "paid", "shipped", "done", "cancelled"]
EVENTS = ["view", "click", "signup", "login", "logout", "purchase", "refund", "error"]
MS_2021 = 1609459200000
MS_2022 = 1640995200000
USAGE = "usage: mongo_seed.py                          load the fixture into RIVET_MONGO_URI and read it back\n       mongo_seed.py {orders|events} COUNT USER_MOD   print the stand tier's Extended JSON"


def sizes() -> dict[str, int]:
    """The document count of each fixture collection, from RIVET_SEED_* or the default."""
    return {
        "users": int(os.environ.get("RIVET_SEED_USERS", "150000")),
        "orders": int(os.environ.get("RIVET_SEED_ORDERS", "150000")),
        "content_items": int(os.environ.get("RIVET_SEED_CONTENT_ITEMS", "5000")),
        "wide_rows": int(os.environ.get("RIVET_SEED_WIDE_ROWS", "200")),
    }


def plan() -> dict[str, int]:
    """Collection -> the documents a load writes; the read-back compares the server's counts with it."""
    return sizes()


def users(n: int, now: datetime.datetime) -> list[dict]:
    """`users`: one small document per user."""
    return [{"_id": i, "name": f"user{i}", "email": f"user{i}@example.com", "created_at": now} for i in range(1, n + 1)]


def orders(n: int, user_count: int, now: datetime.datetime) -> list[dict]:
    """`orders`: one order per id, its user cycling over `user_count`."""
    return [
        {
            "_id": i,
            "user_id": ((i - 1) % user_count) + 1,
            "product": PRODUCTS[i % len(PRODUCTS)],
            "quantity": (i % 9) + 1,
            "price": round(i % 500, 2),
            "status": FIXTURE_STATUSES[i % len(FIXTURE_STATUSES)],
            "ordered_at": now,
            "updated_at": now,
        }
        for i in range(1, n + 1)
    ]


def content_items(n: int, now: datetime.datetime) -> list[dict]:
    """`content_items`: the wide documents, a body and raw_html that dwarf the key, plus nested `metadata`."""
    return [
        {
            "_id": i,
            "title": f"item {i}",
            "body": f"body-{i} " * 120,
            "raw_html": f"<p>item {i}</p>" * 60,
            "metadata": {"source": "seed", "rev": i % 7, "tags": ["a", "b", "c"]},
            "author_name": f"author{i % 50}",
            "author_email": f"author{i % 50}@example.com",
            "category": ["news", "blog", "docs"][i % 3],
            "status": ["draft", "published", "archived"][i % 3],
            "view_count": i * 3,
            "word_count": 120,
            "created_at": now,
            "updated_at": now,
        }
        for i in range(1, n + 1)
    ]


def wide_rows(n: int) -> list[dict]:
    """`wide_rows`: documents of 1 MiB, the id zero-padded to 8 characters and 24 letters, repeated 32768 times."""
    return [{"_id": i, "payload": (f"{i:08d}" + "abcdefghijklmnopqrstuvwx") * 32768} for i in range(1, n + 1)]


def load() -> int:
    """Drop and rebuild every fixture collection in RIVET_MONGO_URI, then read back each count; 0 when every count holds."""
    from pymongo import MongoClient

    db = MongoClient(URI).get_default_database(DB)
    now = datetime.datetime.now(datetime.timezone.utc)
    n = sizes()
    docs = {
        "users": users(n["users"], now),
        "orders": orders(n["orders"], max(1, n["users"]), now),
        "content_items": content_items(n["content_items"], now),
        "wide_rows": wide_rows(n["wide_rows"]),
    }
    for name, rows in docs.items():
        db[name].drop()
        if rows:
            db[name].insert_many(rows)
    bad = 0
    for name, want in plan().items():
        got = db[name].count_documents({})
        print(f"seeded {db.name}.{name}: the server holds {got}, the seed writes {want}")
        bad += got != want
    return 1 if bad else 0


def stand_orders(count: int, user_mod: int) -> None:
    """The stand tier's `orders` as Extended JSON, a pure function of the row number with pinned BSON types."""
    out = sys.stdout
    for n in range(1, count + 1):
        order_date = MS_2021 + (n % 730) * 86400000
        created_at = order_date + (n % 86400) * 1000
        out.write(
            '{"_id":{"$numberInt":"%d"},'
            '"user_id":{"$numberInt":"%d"},'
            '"amount":%.2f,'
            '"status":"%s",'
            '"order_date":{"$date":{"$numberLong":"%d"}},'
            '"created_at":{"$date":{"$numberLong":"%d"}}}\n'
            % (n, (n % user_mod) + 1, ((n * 17) % 500000) / 100, STAND_STATUSES[n % 5], order_date, created_at)
        )


def stand_events(count: int, user_mod: int) -> None:
    """The stand tier's `events` as Extended JSON, a pure function of the row number with pinned BSON types."""
    out = sys.stdout
    for n in range(1, count + 1):
        occurred_at = MS_2022 + (n % 31536000) * 1000
        out.write(
            '{"_id":{"$numberLong":"%d"},'
            '"user_id":{"$numberInt":"%d"},'
            '"event_type":"%s",'
            '"payload":{"seq":{"$numberInt":"%d"},"grp":{"$numberInt":"%d"}},'
            '"occurred_at":{"$date":{"$numberLong":"%d"}}}\n'
            % (n, (n % user_mod) + 1, EVENTS[n % 8], n, n % 100, occurred_at)
        )


def main(argv: list[str]) -> int:
    """No argument loads the fixture; `{orders|events} COUNT USER_MOD` prints the stand tier's stream."""
    if not argv:
        return load()
    if len(argv) != 3 or argv[0] not in ("orders", "events"):
        sys.exit(USAGE)
    (stand_orders if argv[0] == "orders" else stand_events)(int(argv[1]), int(argv[2]))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
