import mysql.connector

# ── Local DB (auth, departments, analytics, login history) ──────
LOCAL_CONFIG = {
    "host": "localhost",
    "user": "root",
    "password": "Krishna@185a",
    "database": "CallHub",
}

# ── Remote shard config ─────────────────────────────────────────
SHARD_HOST     = "10.0.116.184"
SHARD_USER     = "Team_randoms"
SHARD_PASSWORD = "password@123"
SHARD_DB       = "Team_randoms"
NUM_SHARDS     = 3

SHARD_PORTS = {
    0: 3307,   # member_id % 3 == 0
    1: 3308,   # member_id % 3 == 1
    2: 3309,   # member_id % 3 == 2
}

def get_connection():
    """Original function — used by auth, departments, analytics."""
    return mysql.connector.connect(**LOCAL_CONFIG)

def get_shard_id(member_id: int) -> int:
    """Which shard does this member_id belong to?"""
    return int(member_id) % NUM_SHARDS

def get_shard_connection(member_id: int):
    """Connect to the right shard for a known member_id."""
    shard_id = get_shard_id(member_id)
    return mysql.connector.connect(
        host=SHARD_HOST, port=SHARD_PORTS[shard_id],
        user=SHARD_USER, password=SHARD_PASSWORD, database=SHARD_DB,
    )

def get_shard_connection_by_id(shard_id: int):
    """Connect to a specific shard by index (0, 1, or 2)."""
    return mysql.connector.connect(
        host=SHARD_HOST, port=SHARD_PORTS[shard_id],
        user=SHARD_USER, password=SHARD_PASSWORD, database=SHARD_DB,
    )

def get_all_shard_connections():
    """Open connections to all 3 shards — for fan-out queries."""
    return [get_shard_connection_by_id(sid) for sid in range(NUM_SHARDS)]