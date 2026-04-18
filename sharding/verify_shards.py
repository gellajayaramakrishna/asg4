#!/usr/bin/env python3
"""
verify_shards.py
================
Connects to all 3 shards and checks:
  - Row count per shard
  - Every member_id is on the correct shard (member_id % 3 == shard_id)
  - No duplicate member_ids across shards

Run with:
    python sharding/verify_shards.py
"""

import mysql.connector

SHARD_HOST     = "10.0.116.184"
SHARD_USER     = "Team_randoms"
SHARD_PASSWORD = "password@123"
SHARD_DB       = "Team_randoms"
SHARD_PORTS    = {0: 3307, 1: 3308, 2: 3309}
NUM_SHARDS     = 3


def get_conn(shard_id):
    return mysql.connector.connect(
        host=SHARD_HOST, port=SHARD_PORTS[shard_id],
        user=SHARD_USER, password=SHARD_PASSWORD,
        database=SHARD_DB,
    )


if __name__ == "__main__":
    print("=" * 55)
    print("CallHub — Shard Verification")
    print("=" * 55)

    total_members = 0
    all_ids       = set()
    any_error     = False

    for shard_id in range(NUM_SHARDS):
        print(f"\n--- Shard {shard_id} (port {SHARD_PORTS[shard_id]}) ---")
        try:
            conn   = get_conn(shard_id)
            cursor = conn.cursor()

            # Which server are we on?
            cursor.execute("SELECT @@hostname")
            print(f"  Hostname : {cursor.fetchone()[0]}")

            # Get all member_ids on this shard
            cursor.execute("SELECT member_id FROM Member")
            ids = [r[0] for r in cursor.fetchall()]

            # Check every id belongs here
            wrong = [i for i in ids if i % NUM_SHARDS != shard_id]

            # Check no overlap with other shards
            overlap = all_ids & set(ids)

            print(f"  Members  : {len(ids)}")
            print(f"  Correct  : {'✓' if not wrong  else f'❌ wrong ids: {wrong}'}")
            print(f"  No dupes : {'✓' if not overlap else f'❌ duplicates: {overlap}'}")

            if wrong or overlap:
                any_error = True

            all_ids.update(ids)
            total_members += len(ids)

            cursor.close()
            conn.close()

        except Exception as e:
            print(f"  ❌ Connection failed: {e}")
            any_error = True

    print(f"\n{'=' * 55}")
    print(f"Total members across all shards : {total_members}")
    print(f"Result : {'✅ ALL CHECKS PASSED' if not any_error else '❌ ERRORS FOUND'}")
    print("=" * 55)