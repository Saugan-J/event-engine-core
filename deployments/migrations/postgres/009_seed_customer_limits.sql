-- Quick fix to test customer metrics API
-- Run this in your Postgres database

-- Create customer_limits table (simplified without foreign key)
CREATE TABLE IF NOT EXISTS customer_limits (
    id SERIAL PRIMARY KEY,
    customer_id VARCHAR(255) NOT NULL UNIQUE,
    input_tokens_limit BIGINT DEFAULT 200000000,
    output_tokens_limit BIGINT DEFAULT 200000000,
    api_calls_limit BIGINT DEFAULT 100000,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- Create index for faster lookups
CREATE INDEX IF NOT EXISTS idx_customer_limits_customer_id ON customer_limits(customer_id);

-- Insert sample customer limits for testing
INSERT INTO customer_limits (
    customer_id, 
    input_tokens_limit, 
    output_tokens_limit, 
    api_calls_limit,
    created_at,
    updated_at
) VALUES 
    ('cust-12345', 10000000, 5000000, 100000, NOW(), NOW()),
    ('cust-67890', 50000000, 25000000, 500000, NOW(), NOW()),
    ('cust-default', 1000000, 500000, 10000, NOW(), NOW())
ON CONFLICT (customer_id) DO UPDATE SET
    input_tokens_limit = EXCLUDED.input_tokens_limit,
    output_tokens_limit = EXCLUDED.output_tokens_limit,
    api_calls_limit = EXCLUDED.api_calls_limit,
    updated_at = NOW();

SELECT * FROM customer_limits;
