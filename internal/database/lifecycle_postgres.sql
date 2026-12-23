CREATE OR REPLACE FUNCTION flux_json_valid(v text) RETURNS boolean
LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    IF v IS NULL THEN
        RETURN false;
    END IF;
    PERFORM v::jsonb;
    RETURN true;
EXCEPTION WHEN others THEN
    RETURN false;
END;
$$;

CREATE OR REPLACE FUNCTION flux_json_type(v text) RETURNS text
LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    IF v IS NULL THEN
        RETURN NULL;
    END IF;
    RETURN pg_catalog.jsonb_typeof(v::jsonb);
EXCEPTION WHEN others THEN
    RETURN NULL;
END;
$$;

CREATE TABLE IF NOT EXISTS lifecycle_installation (
    singleton INTEGER NOT NULL CHECK(singleton = 1),
    panel_id TEXT NOT NULL CHECK(length(panel_id) = 36),
    schema_version INTEGER NOT NULL CHECK(schema_version > 0),
    PRIMARY KEY(singleton)
);

CREATE TABLE IF NOT EXISTS cutover_unit (
    unit_id TEXT NOT NULL CHECK(length(unit_id) > 0),
    mode TEXT NOT NULL CHECK(mode IN ('legacy','shadow','draining','seeded','active','retired')),
    manifest_hash TEXT NOT NULL,
    barrier_id TEXT NOT NULL,
    legacy_mapping TEXT NOT NULL CHECK(flux_json_valid(legacy_mapping)),
    checkpoint TEXT NOT NULL,
    seed_acks TEXT NOT NULL CHECK(flux_json_valid(seed_acks)),
    PRIMARY KEY(unit_id)
);

CREATE TABLE IF NOT EXISTS lifecycle_identity (
    id TEXT NOT NULL CHECK(length(id) > 0),
    kind TEXT NOT NULL CHECK(kind IN ('contract','client','inbound')),
    row_id BIGINT CHECK(row_id > 0),
    retired BOOLEAN NOT NULL,
    CHECK((row_id IS NULL) = retired),
    UNIQUE(kind, row_id),
    PRIMARY KEY(id)
);

CREATE TABLE IF NOT EXISTS lifecycle_contract (
    contract_id TEXT NOT NULL CHECK(length(contract_id) > 0),
    unit_id TEXT NOT NULL CHECK(length(unit_id) > 0),
    authority_id TEXT NOT NULL CHECK(length(authority_id) > 0),
    epoch BIGINT NOT NULL CHECK(epoch > 0),
    role TEXT NOT NULL CHECK(role IN ('local','master','node')),
    owner TEXT NOT NULL CHECK(owner IN ('local','master')),
    kind TEXT NOT NULL CHECK(kind IN ('standalone','account')),
    binding_id TEXT NOT NULL CHECK(length(binding_id) > 0),
    period BIGINT NOT NULL CHECK(period > 0),
    revision BIGINT NOT NULL CHECK(revision > 0),
    end_ms BIGINT NOT NULL CHECK(end_ms >= 0),
    delayed_ms BIGINT NOT NULL CHECK(delayed_ms >= 0),
    activation_period BIGINT CHECK(activation_period > 0),
    activation_version BIGINT NOT NULL CHECK(activation_version >= 0),
    first_use_ms BIGINT NOT NULL CHECK(first_use_ms >= 0),
    mode TEXT NOT NULL CHECK(mode IN ('none','interval','week','month')),
    value BIGINT NOT NULL CHECK(value >= 0),
    zone TEXT NOT NULL CHECK(length(zone) > 0),
    cap BIGINT NOT NULL CHECK(cap >= 0),
    quota_bytes BIGINT NOT NULL CHECK(quota_bytes >= 0),
    spent BIGINT NOT NULL CHECK(spent >= 0),
    stops TEXT NOT NULL CHECK(flux_json_valid(stops) AND flux_json_type(stops) = 'array'),
    armed BOOLEAN NOT NULL,
    schema_version INTEGER NOT NULL CHECK(schema_version = 1),
    parent_reset_generation BIGINT NOT NULL CHECK(parent_reset_generation >= 0),
    deleted BOOLEAN NOT NULL,
    CHECK(cap = 0 OR spent <= cap),
    CHECK((role = 'local') = (owner = 'local')),
    CHECK(end_ms = 0 OR delayed_ms = 0),
    CHECK((mode = 'none' AND value = 0 AND NOT armed) OR (mode = 'interval' AND value BETWEEN 1 AND 36500) OR (mode = 'week' AND value BETWEEN 1 AND 7) OR (mode = 'month' AND value BETWEEN 1 AND 31)),
    PRIMARY KEY(contract_id)
);

CREATE TABLE IF NOT EXISTS lifecycle_member (
    client_id TEXT NOT NULL CHECK(length(client_id) > 0),
    client_row_id BIGINT CHECK(client_row_id > 0),
    contract_id TEXT NOT NULL CHECK(length(contract_id) > 0),
    membership BIGINT NOT NULL CHECK(membership > 0),
    member_revision BIGINT NOT NULL CHECK(member_revision > 0),
    "window" BIGINT NOT NULL CHECK("window" >= 0),
    child TEXT NOT NULL CHECK(flux_json_valid(child)),
    stops TEXT NOT NULL CHECK(flux_json_valid(stops) AND flux_json_type(stops) = 'array'),
    sources TEXT NOT NULL CHECK(flux_json_valid(sources) AND flux_json_type(sources) = 'array'),
    deleted BOOLEAN NOT NULL,
    UNIQUE(client_row_id),
    CHECK((client_row_id IS NULL) = deleted),
    PRIMARY KEY(client_id)
);

CREATE TABLE IF NOT EXISTS lifecycle_binding (
    client_id TEXT NOT NULL CHECK(length(client_id) > 0),
    membership BIGINT NOT NULL CHECK(membership > 0),
    contract_id TEXT NOT NULL CHECK(length(contract_id) > 0),
    source_id TEXT NOT NULL CHECK(length(source_id) > 0),
    stream_id TEXT NOT NULL CHECK(length(stream_id) > 0),
    inbound_id TEXT NOT NULL CHECK(length(inbound_id) > 0),
    email TEXT NOT NULL CHECK(length(email) > 0),
    landing_tag TEXT NOT NULL,
    closed BOOLEAN NOT NULL,
    PRIMARY KEY(client_id, membership, source_id, stream_id, inbound_id)
);

CREATE TABLE IF NOT EXISTS lifecycle_event (
    authority_id TEXT NOT NULL CHECK(length(authority_id) > 0),
    epoch BIGINT NOT NULL CHECK(epoch > 0),
    command_id TEXT NOT NULL CHECK(length(command_id) > 0),
    contract_id TEXT NOT NULL CHECK(length(contract_id) > 0),
    client_id TEXT,
    request_hash TEXT NOT NULL CHECK(length(request_hash) = 64),
    actor TEXT NOT NULL CHECK(length(actor) > 0),
    expected_revision BIGINT NOT NULL CHECK(expected_revision > 0),
    expected_member_revision BIGINT CHECK(expected_member_revision > 0),
    event_ms BIGINT NOT NULL CHECK(event_ms >= 0),
    before_state TEXT NOT NULL CHECK(flux_json_valid(before_state)),
    after_state TEXT NOT NULL CHECK(flux_json_valid(after_state)),
    result TEXT NOT NULL CHECK(flux_json_valid(result)),
    old_period BIGINT CHECK(old_period > 0),
    CHECK((client_id IS NULL) = (expected_member_revision IS NULL)),
    UNIQUE(contract_id, old_period),
    PRIMARY KEY(authority_id, epoch, command_id)
);

CREATE TABLE IF NOT EXISTS usage_cursor (
    client_id TEXT NOT NULL CHECK(length(client_id) > 0),
    source_id TEXT NOT NULL CHECK(length(source_id) > 0),
    stream_id TEXT NOT NULL CHECK(length(stream_id) > 0),
    "window" BIGINT NOT NULL CHECK("window" >= 0),
    origin_id TEXT NOT NULL CHECK(length(origin_id) > 0),
    enrollment_id TEXT NOT NULL CHECK(length(enrollment_id) > 0),
    membership BIGINT NOT NULL CHECK(membership > 0),
    seq BIGINT NOT NULL CHECK(seq >= 0),
    seed_up BIGINT NOT NULL CHECK(seed_up >= 0),
    seed_down BIGINT NOT NULL CHECK(seed_down >= 0),
    up BIGINT NOT NULL CHECK(up >= 0),
    down BIGINT NOT NULL CHECK(down >= 0),
    closed BOOLEAN NOT NULL,
    final BOOLEAN NOT NULL,
    receipt TEXT NOT NULL CHECK(flux_json_valid(receipt)),
    digest TEXT NOT NULL,
    PRIMARY KEY(client_id, source_id, stream_id, "window")
);

CREATE TABLE IF NOT EXISTS usage_hour (
    client_id TEXT NOT NULL CHECK(length(client_id) > 0),
    source_id TEXT NOT NULL CHECK(length(source_id) > 0),
    stream_id TEXT NOT NULL CHECK(length(stream_id) > 0),
    "window" BIGINT NOT NULL CHECK("window" >= 0),
    batch BIGINT NOT NULL CHECK(batch >= 0),
    start_ms BIGINT NOT NULL CHECK(start_ms >= 0),
    inbound_id TEXT NOT NULL,
    landing_tag TEXT NOT NULL,
    up BIGINT NOT NULL CHECK(up >= 0),
    down BIGINT NOT NULL CHECK(down >= 0),
    seq BIGINT NOT NULL CHECK(seq >= 0),
    CHECK(start_ms % 3600000 = 0),
    PRIMARY KEY(client_id, source_id, stream_id, "window", batch, start_ms, inbound_id, landing_tag)
);

CREATE TABLE IF NOT EXISTS usage_pending (
    start_ms BIGINT NOT NULL CHECK(start_ms >= 0),
    origin_node BIGINT NOT NULL CHECK(origin_node >= 0),
    email TEXT NOT NULL CHECK(length(email) > 0),
    landing_tag TEXT NOT NULL,
    up BIGINT NOT NULL CHECK(up >= 0),
    down BIGINT NOT NULL CHECK(down >= 0),
    CHECK(start_ms % 3600000 = 0),
    PRIMARY KEY(start_ms, origin_node, email, landing_tag)
);

CREATE TABLE IF NOT EXISTS sample_fence (
    source_id TEXT NOT NULL CHECK(length(source_id) > 0),
    collector_epoch BIGINT NOT NULL CHECK(collector_epoch > 0),
    seq BIGINT NOT NULL CHECK(seq >= 0),
    digest TEXT NOT NULL CHECK(length(digest) > 0),
    PRIMARY KEY(source_id, collector_epoch)
);

CREATE TABLE IF NOT EXISTS lifecycle_account_contribution (
    parent_contract_id TEXT NOT NULL CHECK(length(parent_contract_id) > 0),
    parent_period BIGINT NOT NULL CHECK(parent_period > 0),
    parent_reset_generation BIGINT NOT NULL CHECK(parent_reset_generation >= 0),
    client_id TEXT NOT NULL CHECK(length(client_id) > 0),
    "window" BIGINT NOT NULL CHECK("window" >= 0),
    bind_baseline_up BIGINT NOT NULL CHECK(bind_baseline_up >= 0),
    bind_baseline_down BIGINT NOT NULL CHECK(bind_baseline_down >= 0),
    retained_up BIGINT NOT NULL CHECK(retained_up >= 0),
    retained_down BIGINT NOT NULL CHECK(retained_down >= 0),
    membership BIGINT NOT NULL CHECK(membership > 0),
    bound BOOLEAN NOT NULL,
    PRIMARY KEY(parent_contract_id, parent_period, parent_reset_generation, client_id, "window")
);

CREATE TABLE IF NOT EXISTS scheduled_open (
    client_id TEXT NOT NULL CHECK(length(client_id) > 0),
    boundary_ms BIGINT NOT NULL CHECK(boundary_ms >= 0),
    "window" BIGINT NOT NULL CHECK("window" >= 0),
    command_id TEXT NOT NULL CHECK(length(command_id) > 0),
    causes TEXT NOT NULL CHECK(flux_json_valid(causes) AND flux_json_type(causes) = 'array'),
    PRIMARY KEY(client_id, boundary_ms)
);

CREATE TABLE IF NOT EXISTS desired_inbound (
    target_id TEXT NOT NULL CHECK(length(target_id) > 0),
    inbound_id TEXT NOT NULL CHECK(length(inbound_id) > 0),
    generation BIGINT NOT NULL CHECK(generation > 0),
    content BYTEA NOT NULL,
    digest TEXT NOT NULL CHECK(length(digest) > 0),
    ack_generation BIGINT NOT NULL CHECK(ack_generation >= 0),
    ack_digest TEXT NOT NULL,
    retry_at_ms BIGINT NOT NULL CHECK(retry_at_ms >= 0),
    retry_count BIGINT NOT NULL CHECK(retry_count >= 0),
    CHECK(ack_generation <= generation),
    PRIMARY KEY(target_id, inbound_id)
);

CREATE TABLE IF NOT EXISTS replica_fence (
    authority_id TEXT NOT NULL CHECK(length(authority_id) > 0),
    target_id TEXT NOT NULL CHECK(length(target_id) > 0),
    auth_kind TEXT NOT NULL CHECK(auth_kind IN ('bearer','mtls')),
    api_token_id BIGINT CHECK(api_token_id > 0),
    mtls_cert_sha256 TEXT,
    pairing_state TEXT NOT NULL CHECK(pairing_state IN ('prepaired','enrolled','fenced')),
    nonce_hash TEXT,
    nonce_deadline_ms BIGINT NOT NULL CHECK(nonce_deadline_ms >= 0),
    epoch BIGINT NOT NULL CHECK(epoch > 0),
    mode TEXT NOT NULL CHECK(mode IN ('legacy','draining','seeded','active','retired')),
    protocol TEXT NOT NULL CHECK(length(protocol) > 0),
    boot_id TEXT NOT NULL,
    highest_versions TEXT NOT NULL CHECK(flux_json_valid(highest_versions)),
    enrollment_result TEXT,
    CHECK(authority_id <> target_id),
    CHECK((auth_kind = 'bearer' AND api_token_id IS NOT NULL AND mtls_cert_sha256 IS NULL) OR (auth_kind = 'mtls' AND api_token_id IS NULL AND mtls_cert_sha256 IS NOT NULL AND length(mtls_cert_sha256) = 64)),
    CHECK(pairing_state <> 'prepaired' OR (nonce_hash IS NOT NULL AND length(nonce_hash) = 64 AND nonce_deadline_ms > 0)),
    PRIMARY KEY(authority_id, target_id)
);

CREATE TABLE IF NOT EXISTS replica_inbound (
    pos BIGSERIAL NOT NULL UNIQUE,
    authority_id TEXT NOT NULL CHECK(length(authority_id) > 0),
    target_id TEXT NOT NULL CHECK(length(target_id) > 0),
    inbound_id TEXT NOT NULL CHECK(length(inbound_id) > 0),
    generation BIGINT NOT NULL CHECK(generation > 0),
    enable_epoch BIGINT NOT NULL CHECK(enable_epoch > 0),
    enabled BOOLEAN NOT NULL,
    deleted BOOLEAN NOT NULL,
    digest TEXT NOT NULL CHECK(length(digest) > 0),
    applied_generation BIGINT NOT NULL CHECK(applied_generation >= 0),
    runtime_status TEXT NOT NULL CHECK(runtime_status IN ('pending','ready','serving','denied')),
    content BYTEA,
    local_inbound_id BIGINT CHECK(local_inbound_id > 0),
    CHECK(applied_generation <= generation),
    PRIMARY KEY(authority_id, target_id, inbound_id)
);

CREATE TABLE IF NOT EXISTS replica_receipt (
    pos BIGSERIAL NOT NULL UNIQUE,
    authority_id TEXT NOT NULL CHECK(length(authority_id) > 0),
    target_id TEXT NOT NULL CHECK(length(target_id) > 0),
    client_id TEXT NOT NULL CHECK(length(client_id) > 0),
    source_id TEXT NOT NULL CHECK(length(source_id) > 0),
    stream_id TEXT NOT NULL CHECK(length(stream_id) > 0),
    "window" BIGINT NOT NULL CHECK("window" >= 0),
    seq BIGINT NOT NULL CHECK(seq >= 0),
    final BOOLEAN NOT NULL,
    PRIMARY KEY(authority_id, target_id, client_id, source_id, stream_id, "window")
);

CREATE TABLE IF NOT EXISTS replica_link (
    pos BIGSERIAL NOT NULL UNIQUE,
    authority_id TEXT NOT NULL CHECK(length(authority_id) > 0),
    target_id TEXT NOT NULL CHECK(length(target_id) > 0),
    inbound_id TEXT NOT NULL CHECK(length(inbound_id) > 0),
    client_id TEXT NOT NULL CHECK(length(client_id) > 0),
    generation BIGINT NOT NULL CHECK(generation > 0),
    removed BOOLEAN NOT NULL,
    grant_key TEXT NOT NULL CHECK(flux_json_valid(grant_key)),
    lease_seq BIGINT NOT NULL CHECK(lease_seq >= 0),
    cutoff_ms BIGINT NOT NULL CHECK(cutoff_ms >= 0),
    issued_ms BIGINT NOT NULL CHECK(issued_ms >= 0),
    status TEXT NOT NULL CHECK(flux_json_valid(status)),
    PRIMARY KEY(authority_id, target_id, inbound_id, client_id)
);

CREATE TABLE IF NOT EXISTS replica_member (
    authority_id TEXT NOT NULL CHECK(length(authority_id) > 0),
    target_id TEXT NOT NULL CHECK(length(target_id) > 0),
    client_id TEXT NOT NULL CHECK(length(client_id) > 0),
    contract_id TEXT NOT NULL CHECK(length(contract_id) > 0),
    membership BIGINT NOT NULL CHECK(membership > 0),
    member_revision BIGINT NOT NULL CHECK(member_revision > 0),
    "window" BIGINT NOT NULL CHECK("window" >= 0),
    period BIGINT NOT NULL CHECK(period > 0),
    spent BIGINT NOT NULL CHECK(spent >= 0),
    policy TEXT NOT NULL CHECK(flux_json_valid(policy)),
    local_deny BOOLEAN NOT NULL,
    deny_reason TEXT NOT NULL DEFAULT '',
    PRIMARY KEY(authority_id, target_id, client_id)
);

CREATE TABLE IF NOT EXISTS master_lease (
    target_id TEXT NOT NULL CHECK(length(target_id) > 0),
    inbound_id TEXT NOT NULL CHECK(length(inbound_id) > 0),
    client_id TEXT NOT NULL CHECK(length(client_id) > 0),
    grant_key TEXT NOT NULL CHECK(flux_json_valid(grant_key)),
    lease_seq BIGINT NOT NULL CHECK(lease_seq > 0),
    issued_ms BIGINT NOT NULL CHECK(issued_ms > 0),
    until_ms BIGINT NOT NULL CHECK(until_ms > issued_ms),
    measurement_id TEXT NOT NULL CHECK(length(measurement_id) > 0),
    payload TEXT CHECK(payload IS NULL OR flux_json_valid(payload)),
    acknowledged BOOLEAN NOT NULL,
    PRIMARY KEY(target_id, inbound_id, client_id)
);

CREATE TABLE IF NOT EXISTS master_peer (
    target_id TEXT NOT NULL CHECK(length(target_id) > 0),
    node_id BIGINT NOT NULL CHECK(node_id > 0),
    authority_id TEXT NOT NULL CHECK(length(authority_id) > 0),
    epoch BIGINT NOT NULL CHECK(epoch > 0),
    nonce_hash TEXT CHECK(nonce_hash IS NULL OR length(nonce_hash) = 64),
    nonce_deadline_ms BIGINT NOT NULL CHECK(nonce_deadline_ms >= 0),
    enrolled BOOLEAN NOT NULL,
    PRIMARY KEY(target_id)
);

CREATE INDEX IF NOT EXISTS lifecycle_due ON lifecycle_contract(end_ms) WHERE NOT deleted AND end_ms > 0;
CREATE INDEX IF NOT EXISTS lifecycle_members ON lifecycle_member(contract_id);
CREATE UNIQUE INDEX IF NOT EXISTS lifecycle_current_binding ON lifecycle_contract(kind, binding_id) WHERE NOT deleted;

CREATE OR REPLACE VIEW lifecycle_invalid_stops AS
WITH states(kind, id, revision, stops, parent) AS (
    SELECT 'contract', contract_id, revision, stops, kind = 'account' FROM lifecycle_contract
    UNION ALL
    SELECT 'member', client_id, member_revision, stops, false FROM lifecycle_member
)
SELECT kind, states.id AS id
FROM states, LATERAL pg_catalog.json_array_elements(states.stops::json) AS entry(value)
GROUP BY kind, states.id, states.revision, states.parent, entry.value->>'scope', entry.value->>'reason'
HAVING count(*) <> 1 OR NOT COALESCE(bool_and(
    pg_catalog.json_typeof(entry.value) = 'object'
    AND (entry.value->>'scope' = kind OR (states.parent AND entry.value->>'scope' = 'parent'))
    AND entry.value->>'reason' IN ('migration_legacy','manual','account','truncated_catch_up','cap_exhausted','expiry','quota')
    AND pg_catalog.json_typeof(entry.value->'actor') = 'string'
    AND length(btrim(entry.value->>'actor')) > 0
    AND CASE
        WHEN pg_catalog.json_typeof(entry.value->'since') = 'number'
            AND (entry.value->>'since') ~ '^-?[0-9]+$'
        THEN (entry.value->>'since')::numeric BETWEEN 1 AND states.revision
        ELSE false
    END
    AND CASE
        WHEN entry.value->>'reason' <> 'quota' THEN
            (entry.value->>'window') IS NULL AND (entry.value->>'period') IS NULL
        WHEN NOT states.parent THEN
            (entry.value->>'period') IS NULL
            AND CASE
                WHEN pg_catalog.json_typeof(entry.value->'window') = 'number'
                    AND (entry.value->>'window') ~ '^-?[0-9]+$'
                THEN (entry.value->>'window')::numeric BETWEEN 0 AND 9223372036854775807
                ELSE false
            END
        ELSE
            (entry.value->>'window') IS NULL
            AND CASE
                WHEN pg_catalog.json_typeof(entry.value->'period') = 'number'
                    AND (entry.value->>'period') ~ '^-?[0-9]+$'
                THEN (entry.value->>'period')::numeric BETWEEN 1 AND 9223372036854775807
                ELSE false
            END
    END
), false);

CREATE OR REPLACE FUNCTION flux_lifecycle_abort() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '%', TG_ARGV[0];
END;
$$;

CREATE OR REPLACE FUNCTION flux_lifecycle_check_stops() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    bad boolean;
    target_id text;
BEGIN
    IF TG_ARGV[0] = 'contract' THEN
        target_id := NEW.contract_id;
    ELSE
        target_id := NEW.client_id;
    END IF;
    EXECUTE format('SELECT EXISTS(SELECT 1 FROM %I.lifecycle_invalid_stops WHERE kind = $1 AND id = $2)', TG_TABLE_SCHEMA)
        INTO bad USING TG_ARGV[0], target_id;
    IF bad THEN
        RAISE EXCEPTION 'invalid lifecycle stop set';
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION flux_lifecycle_purchase_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    dup boolean;
BEGIN
    IF NEW.old_period IS NOT NULL THEN
        EXECUTE format('SELECT EXISTS(SELECT 1 FROM %I.lifecycle_event WHERE contract_id = $1 AND old_period = $2)', TG_TABLE_SCHEMA)
            INTO dup USING NEW.contract_id, NEW.old_period;
        IF dup THEN
            RAISE EXCEPTION 'duplicate lifecycle purchase';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS lifecycle_installation_immutable ON lifecycle_installation;
CREATE TRIGGER lifecycle_installation_immutable BEFORE UPDATE OF panel_id ON lifecycle_installation
FOR EACH ROW EXECUTE FUNCTION flux_lifecycle_abort('immutable lifecycle identity or event');

DROP TRIGGER IF EXISTS lifecycle_installation_retain ON lifecycle_installation;
CREATE TRIGGER lifecycle_installation_retain BEFORE DELETE ON lifecycle_installation
FOR EACH ROW EXECUTE FUNCTION flux_lifecycle_abort('retain lifecycle history');

DROP TRIGGER IF EXISTS lifecycle_identity_immutable ON lifecycle_identity;
CREATE TRIGGER lifecycle_identity_immutable BEFORE UPDATE OF id, kind ON lifecycle_identity
FOR EACH ROW EXECUTE FUNCTION flux_lifecycle_abort('immutable lifecycle identity or event');

DROP TRIGGER IF EXISTS lifecycle_identity_retain ON lifecycle_identity;
CREATE TRIGGER lifecycle_identity_retain BEFORE DELETE ON lifecycle_identity
FOR EACH ROW EXECUTE FUNCTION flux_lifecycle_abort('retain lifecycle history');

DROP TRIGGER IF EXISTS lifecycle_no_reuse ON lifecycle_identity;
CREATE TRIGGER lifecycle_no_reuse BEFORE UPDATE ON lifecycle_identity
FOR EACH ROW WHEN (OLD.retired OR (NOT NEW.retired AND NEW.row_id IS DISTINCT FROM OLD.row_id))
EXECUTE FUNCTION flux_lifecycle_abort('retired or rebound lifecycle identity');

DROP TRIGGER IF EXISTS lifecycle_contract_immutable ON lifecycle_contract;
CREATE TRIGGER lifecycle_contract_immutable BEFORE UPDATE OF contract_id, binding_id, kind ON lifecycle_contract
FOR EACH ROW EXECUTE FUNCTION flux_lifecycle_abort('immutable lifecycle identity or event');

DROP TRIGGER IF EXISTS lifecycle_contract_no_reuse ON lifecycle_contract;
CREATE TRIGGER lifecycle_contract_no_reuse BEFORE UPDATE ON lifecycle_contract
FOR EACH ROW WHEN (OLD.deleted)
EXECUTE FUNCTION flux_lifecycle_abort('retired lifecycle contract');

DROP TRIGGER IF EXISTS lifecycle_contract_retain ON lifecycle_contract;
CREATE TRIGGER lifecycle_contract_retain BEFORE DELETE ON lifecycle_contract
FOR EACH ROW EXECUTE FUNCTION flux_lifecycle_abort('retain lifecycle history');

DROP TRIGGER IF EXISTS lifecycle_member_immutable ON lifecycle_member;
CREATE TRIGGER lifecycle_member_immutable BEFORE UPDATE OF client_id ON lifecycle_member
FOR EACH ROW EXECUTE FUNCTION flux_lifecycle_abort('immutable lifecycle identity or event');

DROP TRIGGER IF EXISTS lifecycle_member_no_reuse ON lifecycle_member;
CREATE TRIGGER lifecycle_member_no_reuse BEFORE UPDATE ON lifecycle_member
FOR EACH ROW WHEN (OLD.deleted OR (NOT NEW.deleted AND NEW.client_row_id IS DISTINCT FROM OLD.client_row_id))
EXECUTE FUNCTION flux_lifecycle_abort('retired or rebound lifecycle member');

DROP TRIGGER IF EXISTS lifecycle_member_retain ON lifecycle_member;
CREATE TRIGGER lifecycle_member_retain BEFORE DELETE ON lifecycle_member
FOR EACH ROW EXECUTE FUNCTION flux_lifecycle_abort('retain lifecycle history');

DROP TRIGGER IF EXISTS lifecycle_event_immutable ON lifecycle_event;
CREATE TRIGGER lifecycle_event_immutable BEFORE UPDATE ON lifecycle_event
FOR EACH ROW EXECUTE FUNCTION flux_lifecycle_abort('immutable lifecycle identity or event');

DROP TRIGGER IF EXISTS lifecycle_event_retain ON lifecycle_event;
CREATE TRIGGER lifecycle_event_retain BEFORE DELETE ON lifecycle_event
FOR EACH ROW EXECUTE FUNCTION flux_lifecycle_abort('retain lifecycle history');

DROP TRIGGER IF EXISTS lifecycle_purchase_insert ON lifecycle_event;
CREATE TRIGGER lifecycle_purchase_insert BEFORE INSERT ON lifecycle_event
FOR EACH ROW EXECUTE FUNCTION flux_lifecycle_purchase_guard();

DROP TRIGGER IF EXISTS lifecycle_contract_stops_insert ON lifecycle_contract;
CREATE TRIGGER lifecycle_contract_stops_insert AFTER INSERT ON lifecycle_contract
FOR EACH ROW EXECUTE FUNCTION flux_lifecycle_check_stops('contract');

DROP TRIGGER IF EXISTS lifecycle_contract_stops_update ON lifecycle_contract;
CREATE TRIGGER lifecycle_contract_stops_update AFTER UPDATE ON lifecycle_contract
FOR EACH ROW EXECUTE FUNCTION flux_lifecycle_check_stops('contract');

DROP TRIGGER IF EXISTS lifecycle_member_stops_insert ON lifecycle_member;
CREATE TRIGGER lifecycle_member_stops_insert AFTER INSERT ON lifecycle_member
FOR EACH ROW EXECUTE FUNCTION flux_lifecycle_check_stops('member');

DROP TRIGGER IF EXISTS lifecycle_member_stops_update ON lifecycle_member;
CREATE TRIGGER lifecycle_member_stops_update AFTER UPDATE ON lifecycle_member
FOR EACH ROW EXECUTE FUNCTION flux_lifecycle_check_stops('member');
