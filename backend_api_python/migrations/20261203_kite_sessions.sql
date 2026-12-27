CREATE TABLE IF NOT EXISTS qd_kite_sessions (
    api_key VARCHAR(64) PRIMARY KEY,
    secret_fingerprint CHAR(64) NOT NULL,
    kite_user_id VARCHAR(32) NOT NULL DEFAULT '',
    encrypted_access_token TEXT NOT NULL,
    created_by_user_id INTEGER,
    expires_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS qd_kite_login_states (
    state VARCHAR(128) PRIMARY KEY,
    user_id INTEGER NOT NULL,
    credential_id INTEGER NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_kite_login_states_expires ON qd_kite_login_states(expires_at);
