CREATE TABLE gateway_keys (
    id TEXT PRIMARY KEY CHECK (length(id) BETWEEN 1 AND 64),
    digest BLOB NOT NULL UNIQUE CHECK (length(digest) = 32),
    aliases TEXT NOT NULL CHECK (json_valid(aliases) AND length(aliases) <= 4500),
    rate INTEGER NOT NULL CHECK (rate BETWEEN 1 AND 10000),
    burst INTEGER NOT NULL CHECK (burst BETWEEN 1 AND 10000),
    concurrency INTEGER NOT NULL CHECK (concurrency BETWEEN 1 AND 128),
    created_at INTEGER NOT NULL CHECK (created_at >= 0),
    revoked_at INTEGER CHECK (revoked_at >= 0)
) STRICT;

CREATE TABLE ledger_clock (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    newest_day INTEGER NOT NULL CHECK (newest_day >= 0)
) STRICT;
INSERT INTO ledger_clock VALUES (1, 0);

CREATE TABLE budget_windows (
    scope TEXT NOT NULL,
    day INTEGER NOT NULL CHECK (day >= 0),
    limit_micro INTEGER NOT NULL CHECK (limit_micro >= 0),
    PRIMARY KEY (scope, day)
) STRICT;

CREATE TABLE attempts (
    id TEXT PRIMARY KEY CHECK (length(id) BETWEEN 1 AND 100),
    request_id TEXT NOT NULL CHECK (length(request_id) BETWEEN 1 AND 64),
    ordinal INTEGER NOT NULL CHECK (ordinal BETWEEN 1 AND 16),
    key_id TEXT NOT NULL REFERENCES gateway_keys(id),
    target TEXT NOT NULL CHECK (length(target) BETWEEN 1 AND 64),
    provider TEXT NOT NULL CHECK (provider IN ('openai', 'anthropic', 'ollama')),
    model TEXT NOT NULL CHECK (length(model) BETWEEN 1 AND 128),
    day INTEGER NOT NULL CHECK (day >= 0),
    pricing_revision TEXT NOT NULL CHECK (length(pricing_revision) BETWEEN 1 AND 64),
    rates TEXT NOT NULL CHECK (json_valid(rates) AND length(rates) <= 512),
    input_estimate INTEGER NOT NULL CHECK (input_estimate >= 0),
    output_allowance INTEGER NOT NULL CHECK (output_allowance > 0),
    reserved_micro INTEGER NOT NULL CHECK (reserved_micro >= 0),
    instance_limit_micro INTEGER NOT NULL CHECK (instance_limit_micro >= 0),
    key_limit_micro INTEGER NOT NULL CHECK (key_limit_micro >= 0),
    state TEXT NOT NULL CHECK (state IN ('reserved','dispatched','uncertain','settled','released','reconciled')),
    evidence_kind TEXT NOT NULL CHECK (evidence_kind IN ('estimated','unknown','partial','reported')),
    evidence TEXT CHECK (json_valid(evidence) AND length(evidence) <= 1024),
    charge_micro INTEGER CHECK (charge_micro >= 0),
    reserved_at INTEGER NOT NULL CHECK (reserved_at >= 0),
    dispatched_at INTEGER CHECK (dispatched_at >= 0),
    finalized_at INTEGER CHECK (finalized_at >= 0),
    UNIQUE (request_id, ordinal),
    CHECK ((state IN ('settled','reconciled')) = (charge_micro IS NOT NULL)),
    CHECK ((state IN ('dispatched','uncertain','settled','reconciled')) = (dispatched_at IS NOT NULL)),
    CHECK ((state IN ('uncertain','settled','released','reconciled')) = (finalized_at IS NOT NULL))
) STRICT;

CREATE INDEX attempts_exposure ON attempts(state, key_id);
CREATE INDEX attempts_spend ON attempts(day, key_id) WHERE state IN ('settled','reconciled');
CREATE INDEX attempts_unresolved ON attempts(id) WHERE state IN ('dispatched','uncertain');

CREATE TABLE ledger_journal (
    sequence INTEGER PRIMARY KEY,
    attempt_id TEXT NOT NULL REFERENCES attempts(id),
    event TEXT NOT NULL CHECK (event IN ('reserve','dispatch','settle','uncertain','recover_release','recover_uncertain','reconcile','release')),
    at INTEGER NOT NULL CHECK (at >= 0),
    amount_micro INTEGER CHECK (amount_micro >= 0),
    reason TEXT CHECK (length(reason) BETWEEN 1 AND 64),
    UNIQUE (attempt_id, event)
) STRICT;
