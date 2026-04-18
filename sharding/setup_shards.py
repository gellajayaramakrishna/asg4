#!/usr/bin/env python3
"""
setup_shards.py
===============
Run this ONCE from the IITGN network.

What it does:
  1. Creates tables on all 3 remote shards (runs shard_schema.sql)
  2. Copies Department and Role to all 3 shards (replicated)
  3. Migrates Members to correct shard based on member_id % 3
  4. Migrates Member_Role to same shard as its member

Run with:
    python sharding/setup_shards.py
"""

import mysql.connector
import os

# ── Local source DB ──────────────────────────────────────────────
LOCAL_CONFIG = {
    "host":     "localhost",
    "user":     "root",
    "password": "Krishna@185a",
    "database": "CallHub",
}

# ── Remote shard config ──────────────────────────────────────────
SHARD_HOST     = "10.0.116.184"
SHARD_USER     = "Team_randoms"
SHARD_PASSWORD = "password@123"
SHARD_DB       = "Team_randoms"
SHARD_PORTS    = {0: 3307, 1: 3308, 2: 3309}
NUM_SHARDS     = 3

SCHEMA_FILE = os.path.join(os.path.dirname(__file__), "shard_schema.sql")


def get_shard_conn(shard_id):
    return mysql.connector.connect(
        host=SHARD_HOST, port=SHARD_PORTS[shard_id],
        user=SHARD_USER, password=SHARD_PASSWORD,
        database=SHARD_DB,
    )


def get_local_conn():
    return mysql.connector.connect(**LOCAL_CONFIG)


# ── Step 1: Create tables on all 3 shards ───────────────────────
def run_schema_on_all_shards():
    print("\n[Step 1] Creating tables on all 3 shards...")

    for shard_id in range(NUM_SHARDS):
        print(f"  Shard {shard_id} (port {SHARD_PORTS[shard_id]})...", end=" ")
        conn   = get_shard_conn(shard_id)
        cursor = conn.cursor()

        # Create Department
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS Department (
                department_id   INT PRIMARY KEY,
                department_name VARCHAR(100) NOT NULL,
                building        VARCHAR(100) NOT NULL,
                opening_hours   TIME NOT NULL,
                closing_hours   TIME NOT NULL,
                hod_member_id   INT NULL
            )
        """)

        # Create Role
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS Role (
                role_id   INT PRIMARY KEY,
                role_name VARCHAR(50) NOT NULL
            )
        """)

        # Create Member (sharded)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS Member (
                member_id     INT PRIMARY KEY,
                member_name   VARCHAR(100) NOT NULL,
                iit_email     VARCHAR(150) UNIQUE NOT NULL,
                primary_phone VARCHAR(15) NOT NULL,
                dob           DATE NOT NULL,
                department_id INT NOT NULL,
                is_at_campus  BOOLEAN NOT NULL,
                join_date     DATE NOT NULL,
                exit_date     DATE NULL
            )
        """)

        # Create Member_Role (sharded)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS Member_Role (
                member_id  INT NOT NULL,
                role_id    INT NOT NULL,
                is_primary BOOLEAN NOT NULL,
                start_date DATE NOT NULL,
                end_date   DATE NULL,
                PRIMARY KEY (member_id, role_id, start_date)
            )
        """)

        # Create Audit_Log
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS Audit_Log (
                audit_id               INT AUTO_INCREMENT PRIMARY KEY,
                performed_by_member_id INT NOT NULL,
                target_member_id       INT NULL,
                action_type            ENUM('INSERT','UPDATE','DELETE','EXPORT','EMERGENCY_VIEW') NOT NULL,
                affected_table         VARCHAR(100) NOT NULL,
                affected_row_pk        VARCHAR(100) NOT NULL,
                old_data               JSON NULL,
                new_data               JSON NULL,
                action_time            DATETIME NOT NULL
            )
        """)

        conn.commit()
        cursor.close()
        conn.close()
        print("done.")

# ── Step 2: Replicate Department and Role to all shards ──────────
def replicate_reference_tables():
    print("\n[Step 2] Replicating Department and Role to all shards...")

    local  = get_local_conn()
    lc     = local.cursor(dictionary=True)

    lc.execute("SELECT * FROM Department")
    departments = lc.fetchall()

    lc.execute("SELECT * FROM Role")
    roles = lc.fetchall()

    lc.close()
    local.close()

    for shard_id in range(NUM_SHARDS):
        conn = get_shard_conn(shard_id)
        cur  = conn.cursor()

        cur.execute("DELETE FROM Department")
        for d in departments:
            cur.execute("""
                INSERT IGNORE INTO Department
                (department_id, department_name, building,
                 opening_hours, closing_hours, hod_member_id)
                VALUES (%s, %s, %s, %s, %s, %s)
            """, (d["department_id"], d["department_name"], d["building"],
                  d["opening_hours"], d["closing_hours"], d["hod_member_id"]))

        cur.execute("DELETE FROM Role")
        for r in roles:
            cur.execute("""
                INSERT IGNORE INTO Role (role_id, role_name)
                VALUES (%s, %s)
            """, (r["role_id"], r["role_name"]))

        conn.commit()
        cur.close()
        conn.close()
        print(f"  Shard {shard_id}: {len(departments)} departments, {len(roles)} roles copied.")


# ── Step 3: Migrate Members to correct shard ────────────────────
def migrate_members():
    print("\n[Step 3] Migrating Members to correct shards...")

    local = get_local_conn()
    lc    = local.cursor(dictionary=True)

    lc.execute("SELECT * FROM Member")
    members = lc.fetchall()

    lc.execute("SELECT * FROM Member_Role")
    member_roles = lc.fetchall()

    lc.close()
    local.close()

    # Group by shard using member_id % 3
    member_buckets = {0: [], 1: [], 2: []}
    role_buckets   = {0: [], 1: [], 2: []}

    for m in members:
        sid = m["member_id"] % NUM_SHARDS
        member_buckets[sid].append(m)

    for mr in member_roles:
        sid = mr["member_id"] % NUM_SHARDS
        role_buckets[sid].append(mr)

    for shard_id in range(NUM_SHARDS):
        conn = get_shard_conn(shard_id)
        cur  = conn.cursor()

        cur.execute("DELETE FROM Member_Role")
        cur.execute("DELETE FROM Member")

        for m in member_buckets[shard_id]:
            cur.execute("""
                INSERT IGNORE INTO Member
                (member_id, member_name, iit_email, primary_phone,
                 dob, department_id, is_at_campus, join_date, exit_date)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, (
                m["member_id"], m["member_name"], m["iit_email"],
                m["primary_phone"], m["dob"], m["department_id"],
                m["is_at_campus"], m["join_date"], m["exit_date"],
            ))

        for mr in role_buckets[shard_id]:
            cur.execute("""
                INSERT IGNORE INTO Member_Role
                (member_id, role_id, is_primary, start_date, end_date)
                VALUES (%s, %s, %s, %s, %s)
            """, (mr["member_id"], mr["role_id"],
                  mr["is_primary"], mr["start_date"], mr["end_date"]))

        conn.commit()
        cur.close()
        conn.close()

        print(f"  Shard {shard_id}: {len(member_buckets[shard_id])} members, "
              f"{len(role_buckets[shard_id])} role rows migrated.")

    return len(members)


# ── Main ─────────────────────────────────────────────────────────
if __name__ == "__main__":
    print("=" * 55)
    print("CallHub — Shard Setup")
    print("Strategy: hash-based  |  Key: member_id % 3")
    print("=" * 55)

    run_schema_on_all_shards()
    replicate_reference_tables()
    migrate_members()

    print("\n✅ Setup complete! Run verify_shards.py to confirm.")