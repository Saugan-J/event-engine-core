-- Seed organizations and users for load testing
-- Mirrors the state of the event-engine Postgres after manual setup

-- Orgs
INSERT INTO organizations (id, name, billing_plan, api_key)
VALUES
    ('org_acme',     'Acme Corp',          'enterprise', 'sk_acme_0000000000000001'),
    ('org_globex',   'Globex Inc',         'enterprise', 'sk_globex_000000000001'),
    ('org_initech',  'Initech LLC',        'pro',        'sk_initech_00000000001'),
    ('org_umbrella', 'Umbrella Labs',      'pro',        'sk_umbrella_0000000001'),
    ('org_wayne',    'Wayne Enterprises',  'enterprise', 'sk_wayne_000000000001')
ON CONFLICT (id) DO NOTHING;

-- Users for org_acme
INSERT INTO users (id, org_id, email, role)
SELECT 'user_acme_' || lpad(gs::text, 2, '0'), 'org_acme',
       'user' || gs || '@acme.example.com', 'member'
FROM generate_series(1, 10) gs
ON CONFLICT (id) DO NOTHING;

-- Users for org_globex
INSERT INTO users (id, org_id, email, role)
SELECT 'user_globex_' || lpad(gs::text, 2, '0'), 'org_globex',
       'user' || gs || '@globex.example.com', 'member'
FROM generate_series(1, 10) gs
ON CONFLICT (id) DO NOTHING;

-- Users for org_initech
INSERT INTO users (id, org_id, email, role)
SELECT 'user_initech_' || lpad(gs::text, 2, '0'), 'org_initech',
       'user' || gs || '@initech.example.com', 'member'
FROM generate_series(1, 10) gs
ON CONFLICT (id) DO NOTHING;

-- Users for org_umbrella
INSERT INTO users (id, org_id, email, role)
SELECT 'user_umbrella_' || lpad(gs::text, 2, '0'), 'org_umbrella',
       'user' || gs || '@umbrella.example.com', 'member'
FROM generate_series(1, 10) gs
ON CONFLICT (id) DO NOTHING;

-- Users for org_wayne
INSERT INTO users (id, org_id, email, role)
SELECT 'user_wayne_' || lpad(gs::text, 2, '0'), 'org_wayne',
       'user' || gs || '@wayne.example.com', 'member'
FROM generate_series(1, 10) gs
ON CONFLICT (id) DO NOTHING;
