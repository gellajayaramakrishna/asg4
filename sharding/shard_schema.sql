-- ================================================================
-- shard_schema.sql
-- Run on ALL 3 shards (ports 3307, 3308, 3309)
-- 
-- Reference tables (Department, Role) are REPLICATED on every shard
-- so that JOINs work locally on each shard.
-- Member and Member_Role are SHARDED — each shard only gets its
-- assigned subset based on member_id % 3
-- ================================================================

USE Team_randoms;

-- Reference table: replicated on all shards (same data everywhere)
CREATE TABLE IF NOT EXISTS Department (
    department_id   INT PRIMARY KEY,
    department_name VARCHAR(100) NOT NULL,
    building        VARCHAR(100) NOT NULL,
    opening_hours   TIME NOT NULL,
    closing_hours   TIME NOT NULL,
    hod_member_id   INT NULL
);

-- Reference table: replicated on all shards
CREATE TABLE IF NOT EXISTS Role (
    role_id   INT PRIMARY KEY,
    role_name VARCHAR(50) NOT NULL
);

-- SHARDED table: only rows where member_id % 3 == this shard's id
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
);

-- SHARDED table: follows Member (same shard as its member_id)
CREATE TABLE IF NOT EXISTS Member_Role (
    member_id  INT NOT NULL,
    role_id    INT NOT NULL,
    is_primary BOOLEAN NOT NULL,
    start_date DATE NOT NULL,
    end_date   DATE NULL,
    PRIMARY KEY (member_id, role_id, start_date)
);

-- Audit log on each shard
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
);