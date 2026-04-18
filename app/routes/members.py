from flask import Blueprint, request, jsonify
from db import (
    get_connection,
    get_shard_connection,
    get_shard_connection_by_id,
    get_shard_id,
    NUM_SHARDS,
    SHARD_PORTS,
)
from rbac import login_required, admin_required, is_admin
import datetime
import json
import os

members_bp = Blueprint('members', __name__)

AUDIT_LOG_PATH = os.path.join(os.path.dirname(__file__), '../../logs/audit.log')

def write_audit_log(performed_by, target_id, action_type, table, row_pk, old_data=None, new_data=None):
    log_entry = {
        "time": str(datetime.datetime.now()),
        "performed_by": performed_by,
        "target_id": target_id,
        "action": action_type,
        "table": table,
        "row_pk": row_pk,
        "old_data": old_data,
        "new_data": new_data
    }
    with open(AUDIT_LOG_PATH, 'a') as f:
        f.write(json.dumps(log_entry) + '\n')

    # Audit always goes to local DB — not sharded
    try:
        conn = get_connection()
        cursor = conn.cursor()
        cursor.execute("""
            INSERT INTO Audit_Log 
            (performed_by_member_id, target_member_id, action_type, 
             affected_table, affected_row_pk, old_data, new_data, action_time)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """, (
            performed_by, target_id, action_type, table, str(row_pk),
            json.dumps(old_data) if old_data else None,
            json.dumps(new_data) if new_data else None,
            datetime.datetime.now()
        ))
        conn.commit()
        cursor.close()
        conn.close()
    except Exception as e:
        print("Audit DB log error:", e)


# NEW: clean helper to convert date/time objects to strings for JSON
def serialise(row: dict) -> dict:
    return {k: (v.isoformat() if hasattr(v, 'isoformat') else v)
            for k, v in row.items()}


# ================================================================
# GET ALL MEMBERS
# CHANGED: fan-out to all 3 shards, merge results, then paginate
# WHY: each shard only has 1/3 of members, so we must query all 3
# ================================================================
@members_bp.route("/members", methods=["GET"])
@login_required
def get_members():
    try:
        page  = int(request.args.get("page",  1))
        limit = int(request.args.get("limit", 20))

        all_members = []

        # Query all 3 shards and collect results
        for shard_id in range(NUM_SHARDS):
            conn   = get_shard_connection_by_id(shard_id)
            cursor = conn.cursor(dictionary=True)
            cursor.execute("""
                SELECT m.member_id, m.member_name, m.iit_email, m.primary_phone,
                       m.is_at_campus, m.join_date, m.exit_date,
                       d.department_name, r.role_name
                FROM Member m
                JOIN Department d   ON m.department_id = d.department_id
                JOIN Member_Role mr ON m.member_id = mr.member_id
                JOIN Role r         ON mr.role_id = r.role_id
                WHERE mr.is_primary = TRUE AND m.exit_date IS NULL
            """)
            rows = cursor.fetchall()
            cursor.close()
            conn.close()
            all_members.extend(rows)

        # Sort by member_id for consistent ordering, then paginate
        all_members.sort(key=lambda x: x["member_id"])
        total        = len(all_members)
        offset       = (page - 1) * limit
        page_members = all_members[offset: offset + limit]

        return jsonify({
            "members":     [serialise(m) for m in page_members],
            "total":       total,
            "page":        page,
            "limit":       limit,
            "total_pages": (total + limit - 1) // limit,
            "shard_info":  "Fan-out across all 3 shards (ports 3307, 3308, 3309)"
        }), 200

    except Exception as e:
        return jsonify({"error": str(e)}), 500


# ================================================================
# GET SINGLE MEMBER
# CHANGED: compute shard from member_id, query only that 1 shard
# WHY: member 7 → 7%3=1 → only port 3308, no need to touch others
# ================================================================
@members_bp.route("/members/<int:member_id>", methods=["GET"])
@login_required
def get_member(member_id):
    shard_id = get_shard_id(member_id)   # e.g. 7 % 3 = 1
    try:
        conn   = get_shard_connection(member_id)  # connects to port 3308
        cursor = conn.cursor(dictionary=True)
        cursor.execute("""
            SELECT m.member_id, m.member_name, m.iit_email, m.primary_phone,
                   m.dob, m.is_at_campus, m.join_date, m.exit_date,
                   d.department_name, r.role_name
            FROM Member m
            JOIN Department d   ON m.department_id = d.department_id
            JOIN Member_Role mr ON m.member_id = mr.member_id
            JOIN Role r         ON mr.role_id = r.role_id
            WHERE m.member_id = %s AND mr.is_primary = TRUE
        """, (member_id,))
        member = cursor.fetchone()
        cursor.close()
        conn.close()

        if not member:
            return jsonify({"error": "Member not found"}), 404

        result = serialise(member)
        result["shard_info"] = f"Fetched from shard {shard_id} (port {SHARD_PORTS[shard_id]})"
        return jsonify(result), 200

    except Exception as e:
        return jsonify({"error": str(e)}), 500


# ================================================================
# ADD NEW MEMBER (Admin only)
# CHANGED: 3 steps:
#   1. Check email uniqueness across ALL shards
#   2. Get global max member_id across all shards, add 1
#   3. Compute target shard for new id, insert only there
# WHY: AUTO_INCREMENT won't work across separate DB servers,
#      so we manually compute the next ID
# ================================================================
@members_bp.route("/members", methods=["POST"])
@admin_required
def add_member():
    data = request.get_json()
    required = ["member_name", "iit_email", "primary_phone", "dob", "department_id", "join_date", "role_id"]

    for field in required:
        if field not in data:
            return jsonify({"error": f"Missing field: {field}"}), 400

    try:
        # Step 1: Check email uniqueness across ALL 3 shards
        for shard_id in range(NUM_SHARDS):
            conn   = get_shard_connection_by_id(shard_id)
            cursor = conn.cursor()
            cursor.execute(
                "SELECT member_id FROM Member WHERE iit_email = %s",
                (data["iit_email"],)
            )
            existing = cursor.fetchone()
            cursor.close()
            conn.close()
            if existing:
                return jsonify({"error": "Email already exists"}), 409

        # Step 2: Find global max member_id across all shards
        global_max = 0
        for shard_id in range(NUM_SHARDS):
            conn   = get_shard_connection_by_id(shard_id)
            cursor = conn.cursor()
            cursor.execute("SELECT COALESCE(MAX(member_id), 0) FROM Member")
            shard_max = cursor.fetchone()[0]
            cursor.close()
            conn.close()
            global_max = max(global_max, shard_max)

        new_member_id = global_max + 1
        target_shard  = get_shard_id(new_member_id)  # decide which shard gets this new member

        # Step 3: Insert on the correct shard only
        conn   = get_shard_connection_by_id(target_shard)
        cursor = conn.cursor()

        cursor.execute("""
            INSERT INTO Member
            (member_id, member_name, iit_email, primary_phone,
             dob, department_id, is_at_campus, join_date)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """, (
            new_member_id,
            data["member_name"],
            data["iit_email"],
            data["primary_phone"],
            data["dob"],
            data["department_id"],
            data.get("is_at_campus", True),
            data["join_date"]
        ))

        cursor.execute("""
            INSERT INTO Member_Role (member_id, role_id, is_primary, start_date)
            VALUES (%s, %s, TRUE, %s)
        """, (new_member_id, data["role_id"], data["join_date"]))

        conn.commit()
        cursor.close()
        conn.close()

        write_audit_log(
            performed_by=request.user["member_id"],
            target_id=new_member_id,
            action_type="INSERT",
            table="Member",
            row_pk=new_member_id,
            new_data=data
        )

        return jsonify({
            "message":    "Member added successfully",
            "member_id":  new_member_id,
            "shard_info": f"Inserted on shard {target_shard} (port {SHARD_PORTS[target_shard]})"
        }), 201

    except Exception as e:
        return jsonify({"error": str(e)}), 500


# ================================================================
# UPDATE MEMBER (Admin only)
# CHANGED: compute shard from member_id, update only that shard
# WHY: member lives on exactly one shard, no need to touch others
# ================================================================
@members_bp.route("/members/<int:member_id>", methods=["PUT"])
@admin_required
def update_member(member_id):
    data     = request.get_json()
    shard_id = get_shard_id(member_id)

    try:
        conn   = get_shard_connection(member_id)  # route to correct shard
        cursor = conn.cursor(dictionary=True)

        cursor.execute("SELECT * FROM Member WHERE member_id = %s", (member_id,))
        old = cursor.fetchone()
        if not old:
            cursor.close()
            conn.close()
            return jsonify({"error": "Member not found"}), 404

        cursor.execute("""
            UPDATE Member
            SET member_name   = %s,
                primary_phone = %s,
                is_at_campus  = %s
            WHERE member_id = %s
        """, (
            data.get("member_name",   old["member_name"]),
            data.get("primary_phone", old["primary_phone"]),
            data.get("is_at_campus",  old["is_at_campus"]),
            member_id
        ))

        conn.commit()
        cursor.close()
        conn.close()

        write_audit_log(
            performed_by=request.user["member_id"],
            target_id=member_id,
            action_type="UPDATE",
            table="Member",
            row_pk=member_id,
            old_data={k: str(v) for k, v in old.items()},
            new_data=data
        )

        return jsonify({
            "message":    "Member updated successfully",
            "shard_info": f"Updated on shard {shard_id} (port {SHARD_PORTS[shard_id]})"
        }), 200

    except Exception as e:
        return jsonify({"error": str(e)}), 500


# ================================================================
# DELETE MEMBER (Admin only)
# CHANGED: compute shard from member_id, soft-delete only there
# WHY: same as update — member lives on exactly one shard
# ================================================================
@members_bp.route("/members/<int:member_id>", methods=["DELETE"])
@admin_required
def delete_member(member_id):
    shard_id = get_shard_id(member_id)

    try:
        conn   = get_shard_connection(member_id)  # route to correct shard
        cursor = conn.cursor(dictionary=True)

        cursor.execute("SELECT * FROM Member WHERE member_id = %s", (member_id,))
        old = cursor.fetchone()
        if not old:
            cursor.close()
            conn.close()
            return jsonify({"error": "Member not found"}), 404

        cursor.execute(
            "UPDATE Member SET exit_date = %s WHERE member_id = %s",
            (datetime.date.today(), member_id)
        )

        conn.commit()
        cursor.close()
        conn.close()

        write_audit_log(
            performed_by=request.user["member_id"],
            target_id=member_id,
            action_type="DELETE",
            table="Member",
            row_pk=member_id,
            old_data={k: str(v) for k, v in old.items()}
        )

        return jsonify({
            "message":    "Member deactivated successfully",
            "shard_info": f"Soft-deleted on shard {shard_id} (port {SHARD_PORTS[shard_id]})"
        }), 200

    except Exception as e:
        return jsonify({"error": str(e)}), 500