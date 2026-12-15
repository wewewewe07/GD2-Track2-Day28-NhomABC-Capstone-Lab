#!/usr/bin/env bash
set -euo pipefail

psql -v ON_ERROR_STOP=1 \
  --username "$POSTGRES_USER" \
  --dbname "postgres" \
  -v cdc_pwd="$CDC_PASSWORD" \
  -v ingest_pwd="$INGEST_DB_PASSWORD" \
  -v app_pwd="$APP_DB_PASSWORD" \
  -v airflow_pwd="$AIRFLOW_DB_PASSWORD" \
  -v litellm_pwd="$LITELLM_DB_PASSWORD" \
  -v langfuse_pwd="$LANGFUSE_DB_PASSWORD" \
  -v agent_pwd="$AGENT_DB_PASSWORD" <<'EOSQL'

-- 1. Tạo các vai trò (roles) tối thiểu quyền theo docs/SERVICES.md
CREATE ROLE cdc WITH LOGIN REPLICATION PASSWORD :'cdc_pwd';
CREATE ROLE ingest WITH LOGIN PASSWORD :'ingest_pwd';
CREATE ROLE agent_app WITH LOGIN PASSWORD :'app_pwd';
CREATE ROLE airflow WITH LOGIN PASSWORD :'airflow_pwd';
CREATE ROLE litellm WITH LOGIN PASSWORD :'litellm_pwd';
CREATE ROLE langfuse WITH LOGIN PASSWORD :'langfuse_pwd';
CREATE ROLE agent_state WITH LOGIN PASSWORD :'agent_pwd';

-- 2. Tạo các database tách biệt cho từng hệ thống
CREATE DATABASE airflow OWNER airflow;
CREATE DATABASE litellm OWNER litellm;
CREATE DATABASE langfuse OWNER langfuse;
CREATE DATABASE agent OWNER agent_state;

-- Bật extension pgvector trên postgres mặc định
CREATE EXTENSION IF NOT EXISTS vector;
EOSQL

# Cấp quyền schema public trên từng DB dịch vụ
for db_pair in "airflow:airflow" "litellm:litellm" "langfuse:langfuse" "agent:agent_state"; do
  db_name="${db_pair%%:*}"
  db_role="${db_pair##*:}"
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$db_name" <<EOSQL
GRANT ALL PRIVILEGES ON DATABASE ${db_name} TO ${db_role};
GRANT ALL ON SCHEMA public TO ${db_role};
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO ${db_role};
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON SEQUENCES TO ${db_role};
EOSQL
done

# Bật pgvector trên DB agent
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "agent" -c "CREATE EXTENSION IF NOT EXISTS vector;"

# 3. Khởi tạo schema, bảng, publication CDC và phân quyền tối thiểu trên DB capstone
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "capstone" <<'EOSQL'
CREATE EXTENSION IF NOT EXISTS vector;

CREATE SCHEMA IF NOT EXISTS crm;
CREATE SCHEMA IF NOT EXISTS erp;
CREATE SCHEMA IF NOT EXISTS serving;

REVOKE ALL ON SCHEMA crm FROM PUBLIC;
REVOKE ALL ON SCHEMA erp FROM PUBLIC;
REVOKE ALL ON SCHEMA serving FROM PUBLIC;

-- Bảng CRM & ERP theo docs/DATA-SPEC.md
CREATE TABLE IF NOT EXISTS crm.accounts (
    id text PRIMARY KEY,
    display_name text NOT NULL,
    region text NOT NULL,
    segment text NOT NULL CHECK (segment IN ('sme', 'mid', 'enterprise')),
    status text NOT NULL CHECK (status IN ('active', 'paused', 'pending')),
    credit_vnd bigint NOT NULL CHECK (credit_vnd >= 0),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS erp.orders (
    id text PRIMARY KEY,
    account_id text NOT NULL REFERENCES crm.accounts(id),
    amount_vnd bigint NOT NULL CHECK (amount_vnd >= 0),
    status text NOT NULL CHECK (status IN ('draft', 'confirmed', 'paid')),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS erp.credit_requests (
    id text PRIMARY KEY,
    account_id text NOT NULL REFERENCES crm.accounts(id),
    requested_vnd bigint NOT NULL CHECK (requested_vnd > 0),
    reason text NOT NULL,
    status text NOT NULL CHECK (status IN ('submitted', 'approved', 'rejected')),
    idempotency_key text NOT NULL UNIQUE,
    updated_at timestamptz NOT NULL DEFAULT now()
);

-- Bảng serving được cập nhật từ bước publish của Lakehouse Gold
CREATE TABLE IF NOT EXISTS serving.account_features (
    account_id text PRIMARY KEY,
    display_name text NOT NULL,
    region text NOT NULL,
    segment text NOT NULL,
    status text NOT NULL,
    credit_vnd bigint NOT NULL,
    confirmed_order_count integer NOT NULL DEFAULT 0,
    confirmed_total_vnd bigint NOT NULL DEFAULT 0,
    open_request_count integer NOT NULL DEFAULT 0,
    gold_version bigint NOT NULL,
    published_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_erp_orders_account_id ON erp.orders(account_id);
CREATE INDEX IF NOT EXISTS idx_erp_credit_requests_account_id ON erp.credit_requests(account_id);

-- Cấu hình CDC (Logical Replication) cho Debezium
ALTER TABLE crm.accounts REPLICA IDENTITY FULL;
ALTER TABLE erp.orders REPLICA IDENTITY FULL;
ALTER TABLE erp.credit_requests REPLICA IDENTITY FULL;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'day28_publication') THEN
        CREATE PUBLICATION day28_publication FOR TABLE crm.accounts, erp.orders, erp.credit_requests;
    END IF;
END
$$;

-- Phân quyền tối thiểu (Least Privilege)
-- a) cdc: REPLICATION + chỉ đọc nguồn CRM/ERP
GRANT CONNECT ON DATABASE capstone TO cdc;
GRANT USAGE ON SCHEMA crm, erp TO cdc;
GRANT SELECT ON ALL TABLES IN SCHEMA crm TO cdc;
GRANT SELECT ON ALL TABLES IN SCHEMA erp TO cdc;

-- b) ingest: ghi bảng serving.* (và đọc nguồn khi đối chiếu)
GRANT CONNECT ON DATABASE capstone TO ingest;
GRANT USAGE ON SCHEMA crm, erp, serving TO ingest;
GRANT SELECT ON ALL TABLES IN SCHEMA crm, erp TO ingest;
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA serving TO ingest;

-- c) agent_app: đọc CRM/ERP/serving, CHỈ INSERT trên erp.credit_requests (không UPDATE/DELETE)
GRANT CONNECT ON DATABASE capstone TO agent_app;
GRANT USAGE ON SCHEMA crm, erp, serving TO agent_app;
GRANT SELECT ON ALL TABLES IN SCHEMA crm TO agent_app;
GRANT SELECT ON ALL TABLES IN SCHEMA erp TO agent_app;
GRANT SELECT ON ALL TABLES IN SCHEMA serving TO agent_app;
GRANT INSERT ON TABLE erp.credit_requests TO agent_app;
EOSQL
