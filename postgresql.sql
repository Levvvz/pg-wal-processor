CREATE DATABASE master_db;
\c master_db
CREATE TABLE host (
    host_id SERIAL PRIMARY KEY,
    name TEXT NOT NULL,
    ip TEXT NOT NULL,
    ram INTEGER,
    cpu INTEGER,
    address TEXT
);

CREATE DATABASE slave_db;
\c slave_db
CREATE TABLE host (
    host_id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    ip TEXT NOT NULL,
    ram INTEGER,
    cpu INTEGER,
    address TEXT
);
CREATE TABLE host_history (
    history_id SERIAL PRIMARY KEY,
    host_id INTEGER NOT NULL,
    name TEXT NOT NULL,
    ip TEXT NOT NULL,
    ram INTEGER,
    cpu INTEGER,
    address TEXT,
    operation CHAR(1) NOT NULL,
    change_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);


\c master_db
ALTER TABLE host REPLICA IDENTITY FULL;
SELECT pg_create_logical_replication_slot('wal_changes_slot', 'pgoutput');
