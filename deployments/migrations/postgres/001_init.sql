-- PostgreSQL Schema for Event Engine
-- Handles: User metadata, Organizations, Invoices, Usage Snapshots

-- Organizations table
CREATE TABLE IF NOT EXISTS organizations (
    id VARCHAR(255) PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    billing_plan VARCHAR(50) DEFAULT 'free',
    api_key VARCHAR(255) UNIQUE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Users table
CREATE TABLE IF NOT EXISTS users (
    id VARCHAR(255) PRIMARY KEY,
    org_id VARCHAR(255) NOT NULL REFERENCES organizations(id),
    email VARCHAR(255) NOT NULL,
    role VARCHAR(50) DEFAULT 'member',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Invoices table (source of truth for billing)
CREATE TABLE IF NOT EXISTS invoices (
    id VARCHAR(255) PRIMARY KEY,
    org_id VARCHAR(255) NOT NULL REFERENCES organizations(id),
    amount DECIMAL(20, 8) NOT NULL,
    currency VARCHAR(10) DEFAULT 'USD',
    status VARCHAR(50) DEFAULT 'pending',
    period_start TIMESTAMP NOT NULL,
    period_end TIMESTAMP NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    paid_at TIMESTAMP
);

-- Usage snapshots for reconciliation
CREATE TABLE IF NOT EXISTS usage_snapshots (
    id VARCHAR(255) PRIMARY KEY,
    org_id VARCHAR(255) NOT NULL REFERENCES organizations(id),
    total_usage DECIMAL(20, 8) NOT NULL,
    event_count BIGINT NOT NULL,
    snapshot_at TIMESTAMP NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Indexes
CREATE INDEX idx_users_org_id ON users(org_id);
CREATE INDEX idx_invoices_org_id ON invoices(org_id);
CREATE INDEX idx_invoices_status ON invoices(status);
CREATE INDEX idx_invoices_period ON invoices(period_start, period_end);
CREATE INDEX idx_usage_snapshots_org_id ON usage_snapshots(org_id);
CREATE INDEX idx_usage_snapshots_snapshot_at ON usage_snapshots(snapshot_at);
CREATE INDEX idx_organizations_api_key ON organizations(api_key);

-- Insert test organization and API key
INSERT INTO organizations (id, name, billing_plan, api_key) 
VALUES ('org_test_001', 'Test Organization', 'pro', 'sk_test_1234567890abcdef')
ON CONFLICT (id) DO NOTHING;

-- Insert test user
INSERT INTO users (id, org_id, email, role)
VALUES ('user_test_001', 'org_test_001', 'test@example.com', 'admin')
ON CONFLICT (id) DO NOTHING;
