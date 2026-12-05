CREATE TABLE operational_records (
    sequence INTEGER PRIMARY KEY,
    request_id TEXT NOT NULL UNIQUE CHECK (length(request_id) = 52),
    captured_at INTEGER NOT NULL CHECK (captured_at >= 0),
    alias TEXT NOT NULL CHECK (length(alias) BETWEEN 1 AND 64),
    complete INTEGER NOT NULL CHECK (complete IN (0, 1)),
    body BLOB NOT NULL CHECK (length(body) BETWEEN 1 AND 65536)
) STRICT;
CREATE INDEX operational_records_age ON operational_records(captured_at, sequence);
