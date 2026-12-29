CREATE TABLE IF NOT EXISTS mailbox_queue (
    msg_id TEXT PRIMARY KEY,
    dest_tag TEXT NOT NULL,
    server_routing_token TEXT,
    opaque_e2ee_blob BYTEA NOT NULL,
    expires_at BIGINT NOT NULL,
    created_at BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_mailbox_dest_tag ON mailbox_queue (dest_tag);
CREATE INDEX IF NOT EXISTS idx_mailbox_expires_at ON mailbox_queue (expires_at);

CREATE TABLE IF NOT EXISTS directory_entries (
    server_routing_token TEXT PRIMARY KEY,
    uid TEXT NOT NULL,
    handle TEXT UNIQUE,
    display_name TEXT NOT NULL,
    ed25519_pub TEXT NOT NULL,
    x25519_pub TEXT NOT NULL,
    sig TEXT NOT NULL DEFAULT '',
    updated_at BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_directory_handle ON directory_entries (handle);
CREATE INDEX IF NOT EXISTS idx_directory_updated_at ON directory_entries (updated_at);

CREATE TABLE IF NOT EXISTS fcm_tokens (
    server_routing_token TEXT PRIMARY KEY,
    fcm_token TEXT NOT NULL,
    updated_at BIGINT NOT NULL
);
