CREATE TABLE IF NOT EXISTS lifecycle_installation (
    singleton INTEGER NOT NULL CHECK(singleton > 0),
    panel_id TEXT NOT NULL CHECK(length(panel_id) > 0),
    schema_version INTEGER NOT NULL CHECK(schema_version > 0),
    CHECK(singleton=1),
    CHECK(length(panel_id)=36),
    PRIMARY KEY(singleton)
) STRICT;

CREATE TABLE IF NOT EXISTS cutover_unit (
    unit_id TEXT NOT NULL CHECK(length(unit_id) > 0),
    mode TEXT NOT NULL CHECK(mode IN ('legacy','shadow','draining','seeded','active','retired')),
    manifest_hash TEXT NOT NULL,
    barrier_id TEXT NOT NULL,
    legacy_mapping TEXT NOT NULL CHECK(json_valid(legacy_mapping)),
    checkpoint TEXT NOT NULL,
    seed_acks TEXT NOT NULL CHECK(json_valid(seed_acks)),
    PRIMARY KEY(unit_id)
) STRICT;

CREATE TABLE IF NOT EXISTS lifecycle_identity (
    id TEXT NOT NULL CHECK(length(id) > 0),
    kind TEXT NOT NULL CHECK(kind IN ('contract','client','inbound')),
    row_id INTEGER CHECK(row_id > 0),
    retired INTEGER NOT NULL CHECK(retired IN (0,1)),
    CHECK((row_id IS NULL)=retired),
    UNIQUE(kind,row_id),
    PRIMARY KEY(id)
) STRICT;

CREATE TABLE IF NOT EXISTS lifecycle_contract (
    contract_id TEXT NOT NULL CHECK(length(contract_id) > 0),
    unit_id TEXT NOT NULL CHECK(length(unit_id) > 0),
    authority_id TEXT NOT NULL CHECK(length(authority_id) > 0),
    epoch INTEGER NOT NULL CHECK(epoch > 0),
    role TEXT NOT NULL CHECK(role IN ('local','master','node')),
    owner TEXT NOT NULL CHECK(owner IN ('local','master')),
    kind TEXT NOT NULL CHECK(kind IN ('standalone','account')),
    binding_id TEXT NOT NULL CHECK(length(binding_id) > 0),
    period INTEGER NOT NULL CHECK(period > 0),
    revision INTEGER NOT NULL CHECK(revision > 0),
    end_ms INTEGER NOT NULL CHECK(end_ms >= 0),
    delayed_ms INTEGER NOT NULL CHECK(delayed_ms >= 0),
    activation_period INTEGER CHECK(activation_period > 0),
    activation_version INTEGER NOT NULL CHECK(activation_version >= 0),
    first_use_ms INTEGER NOT NULL CHECK(first_use_ms >= 0),
    mode TEXT NOT NULL CHECK(mode IN ('none','interval','week','month')),
    value INTEGER NOT NULL CHECK(value >= 0),
    zone TEXT NOT NULL CHECK(length(zone) > 0),
    cap INTEGER NOT NULL CHECK(cap >= 0),
    quota_bytes INTEGER NOT NULL CHECK(quota_bytes >= 0),
    spent INTEGER NOT NULL CHECK(spent >= 0),
    stops TEXT NOT NULL CHECK(json_valid(stops) AND json_type(stops)='array'),
    armed INTEGER NOT NULL CHECK(armed IN (0,1)),
    schema_version INTEGER NOT NULL CHECK(schema_version > 0),
    parent_reset_generation INTEGER NOT NULL CHECK(parent_reset_generation >= 0),
    deleted INTEGER NOT NULL CHECK(deleted IN (0,1)),
    CHECK(cap=0 OR spent<=cap),
    CHECK((role='local')=(owner='local')),
    CHECK(end_ms=0 OR delayed_ms=0),
    CHECK(schema_version=1),
    CHECK((mode='none' AND value=0 AND armed=0) OR (mode='interval' AND value BETWEEN 1 AND 36500) OR (mode='week' AND value BETWEEN 1 AND 7) OR (mode='month' AND value BETWEEN 1 AND 31)),
    PRIMARY KEY(contract_id)
) STRICT;

CREATE TABLE IF NOT EXISTS lifecycle_member (
    client_id TEXT NOT NULL CHECK(length(client_id) > 0),
    client_row_id INTEGER CHECK(client_row_id > 0),
    contract_id TEXT NOT NULL CHECK(length(contract_id) > 0),
    membership INTEGER NOT NULL CHECK(membership > 0),
    member_revision INTEGER NOT NULL CHECK(member_revision > 0),
    window INTEGER NOT NULL CHECK(window >= 0),
    child TEXT NOT NULL CHECK(json_valid(child)),
    stops TEXT NOT NULL CHECK(json_valid(stops) AND json_type(stops)='array'),
    sources TEXT NOT NULL CHECK(json_valid(sources) AND json_type(sources)='array'),
    deleted INTEGER NOT NULL CHECK(deleted IN (0,1)),
    UNIQUE(client_row_id),
    CHECK((client_row_id IS NULL)=deleted),
    PRIMARY KEY(client_id)
) STRICT;

CREATE TABLE IF NOT EXISTS lifecycle_binding (
    client_id TEXT NOT NULL CHECK(length(client_id) > 0),
    membership INTEGER NOT NULL CHECK(membership > 0),
    contract_id TEXT NOT NULL CHECK(length(contract_id) > 0),
    source_id TEXT NOT NULL CHECK(length(source_id) > 0),
    stream_id TEXT NOT NULL CHECK(length(stream_id) > 0),
    inbound_id TEXT NOT NULL CHECK(length(inbound_id) > 0),
    email TEXT NOT NULL CHECK(length(email) > 0),
    landing_tag TEXT NOT NULL,
    closed INTEGER NOT NULL CHECK(closed IN (0,1)),
    PRIMARY KEY(client_id,membership,source_id,stream_id,inbound_id)
) STRICT;

CREATE TABLE IF NOT EXISTS lifecycle_event (
    authority_id TEXT NOT NULL CHECK(length(authority_id) > 0),
    epoch INTEGER NOT NULL CHECK(epoch > 0),
    command_id TEXT NOT NULL CHECK(length(command_id) > 0),
    contract_id TEXT NOT NULL CHECK(length(contract_id) > 0),
    client_id TEXT,
    request_hash TEXT NOT NULL CHECK(length(request_hash) > 0),
    actor TEXT NOT NULL CHECK(length(actor) > 0),
    expected_revision INTEGER NOT NULL CHECK(expected_revision > 0),
    expected_member_revision INTEGER CHECK(expected_member_revision > 0),
    event_ms INTEGER NOT NULL CHECK(event_ms >= 0),
    before_state TEXT NOT NULL CHECK(json_valid(before_state)),
    after_state TEXT NOT NULL CHECK(json_valid(after_state)),
    result TEXT NOT NULL CHECK(json_valid(result)),
    old_period INTEGER CHECK(old_period > 0),
    CHECK(length(request_hash)=64),
    CHECK((client_id IS NULL)=(expected_member_revision IS NULL)),
    UNIQUE(contract_id,old_period),
    PRIMARY KEY(authority_id,epoch,command_id)
) STRICT;

CREATE TABLE IF NOT EXISTS usage_cursor (
    client_id TEXT NOT NULL CHECK(length(client_id) > 0),
    source_id TEXT NOT NULL CHECK(length(source_id) > 0),
    stream_id TEXT NOT NULL CHECK(length(stream_id) > 0),
    window INTEGER NOT NULL CHECK(window >= 0),
    origin_id TEXT NOT NULL CHECK(length(origin_id) > 0),
    enrollment_id TEXT NOT NULL CHECK(length(enrollment_id) > 0),
    membership INTEGER NOT NULL CHECK(membership > 0),
    seq INTEGER NOT NULL CHECK(seq >= 0),
    seed_up INTEGER NOT NULL CHECK(seed_up >= 0),
    seed_down INTEGER NOT NULL CHECK(seed_down >= 0),
    up INTEGER NOT NULL CHECK(up >= 0),
    down INTEGER NOT NULL CHECK(down >= 0),
    closed INTEGER NOT NULL CHECK(closed IN (0,1)),
    final INTEGER NOT NULL CHECK(final IN (0,1)),
    receipt TEXT NOT NULL CHECK(json_valid(receipt)),
    digest TEXT NOT NULL,
    PRIMARY KEY(client_id,source_id,stream_id,window)
) STRICT;

CREATE TABLE IF NOT EXISTS usage_hour (
    client_id TEXT NOT NULL CHECK(length(client_id) > 0),
    source_id TEXT NOT NULL CHECK(length(source_id) > 0),
    stream_id TEXT NOT NULL CHECK(length(stream_id) > 0),
    window INTEGER NOT NULL CHECK(window >= 0),
    batch INTEGER NOT NULL CHECK(batch >= 0),
    start_ms INTEGER NOT NULL CHECK(start_ms >= 0),
    inbound_id TEXT NOT NULL,
    landing_tag TEXT NOT NULL,
    up INTEGER NOT NULL CHECK(up >= 0),
    down INTEGER NOT NULL CHECK(down >= 0),
    seq INTEGER NOT NULL CHECK(seq >= 0),
    CHECK(start_ms%3600000=0),
    PRIMARY KEY(client_id,source_id,stream_id,window,batch,start_ms,inbound_id,landing_tag)
) STRICT;

CREATE TABLE IF NOT EXISTS usage_pending (
    start_ms INTEGER NOT NULL CHECK(start_ms >= 0),
    origin_node INTEGER NOT NULL CHECK(origin_node >= 0),
    email TEXT NOT NULL CHECK(length(email) > 0),
    landing_tag TEXT NOT NULL,
    up INTEGER NOT NULL CHECK(up >= 0),
    down INTEGER NOT NULL CHECK(down >= 0),
    CHECK(start_ms%3600000=0),
    PRIMARY KEY(start_ms,origin_node,email,landing_tag)
) STRICT;

CREATE TABLE IF NOT EXISTS sample_fence (
    source_id TEXT NOT NULL CHECK(length(source_id) > 0),
    collector_epoch INTEGER NOT NULL CHECK(collector_epoch > 0),
    seq INTEGER NOT NULL CHECK(seq >= 0),
    digest TEXT NOT NULL CHECK(length(digest) > 0),
    PRIMARY KEY(source_id,collector_epoch)
) STRICT;

CREATE TABLE IF NOT EXISTS lifecycle_account_contribution (
    parent_contract_id TEXT NOT NULL CHECK(length(parent_contract_id) > 0),
    parent_period INTEGER NOT NULL CHECK(parent_period > 0),
    parent_reset_generation INTEGER NOT NULL CHECK(parent_reset_generation >= 0),
    client_id TEXT NOT NULL CHECK(length(client_id) > 0),
    window INTEGER NOT NULL CHECK(window >= 0),
    bind_baseline_up INTEGER NOT NULL CHECK(bind_baseline_up >= 0),
    bind_baseline_down INTEGER NOT NULL CHECK(bind_baseline_down >= 0),
    retained_up INTEGER NOT NULL CHECK(retained_up >= 0),
    retained_down INTEGER NOT NULL CHECK(retained_down >= 0),
    membership INTEGER NOT NULL CHECK(membership > 0),
    bound INTEGER NOT NULL CHECK(bound IN (0,1)),
    PRIMARY KEY(parent_contract_id,parent_period,parent_reset_generation,client_id,window)
) STRICT;

CREATE TABLE IF NOT EXISTS scheduled_open (
    client_id TEXT NOT NULL CHECK(length(client_id) > 0),
    boundary_ms INTEGER NOT NULL CHECK(boundary_ms >= 0),
    window INTEGER NOT NULL CHECK(window >= 0),
    command_id TEXT NOT NULL CHECK(length(command_id) > 0),
    causes TEXT NOT NULL CHECK(json_valid(causes) AND json_type(causes)='array'),
    PRIMARY KEY(client_id,boundary_ms)
) STRICT;

CREATE TABLE IF NOT EXISTS desired_inbound (
    target_id TEXT NOT NULL CHECK(length(target_id) > 0),
    inbound_id TEXT NOT NULL CHECK(length(inbound_id) > 0),
    generation INTEGER NOT NULL CHECK(generation > 0),
    content BLOB NOT NULL,
    digest TEXT NOT NULL CHECK(length(digest) > 0),
    ack_generation INTEGER NOT NULL CHECK(ack_generation >= 0),
    ack_digest TEXT NOT NULL,
    retry_at_ms INTEGER NOT NULL CHECK(retry_at_ms >= 0),
    retry_count INTEGER NOT NULL CHECK(retry_count >= 0),
    CHECK(ack_generation<=generation),
    PRIMARY KEY(target_id,inbound_id)
) STRICT;

CREATE TABLE IF NOT EXISTS replica_fence (
    authority_id TEXT NOT NULL CHECK(length(authority_id) > 0),
    target_id TEXT NOT NULL CHECK(length(target_id) > 0),
    auth_kind TEXT NOT NULL CHECK(auth_kind IN ('bearer','mtls')),
    api_token_id INTEGER CHECK(api_token_id > 0),
    mtls_cert_sha256 TEXT,
    pairing_state TEXT NOT NULL CHECK(pairing_state IN ('prepaired','enrolled','fenced')),
    nonce_hash TEXT,
    nonce_deadline_ms INTEGER NOT NULL CHECK(nonce_deadline_ms >= 0),
    epoch INTEGER NOT NULL CHECK(epoch > 0),
    mode TEXT NOT NULL CHECK(mode IN ('legacy','draining','seeded','active','retired')),
    protocol TEXT NOT NULL CHECK(length(protocol) > 0),
    boot_id TEXT NOT NULL,
    highest_versions TEXT NOT NULL CHECK(json_valid(highest_versions)),
    enrollment_result TEXT,
    CHECK(authority_id<>target_id),
    CHECK((auth_kind='bearer' AND api_token_id IS NOT NULL AND mtls_cert_sha256 IS NULL) OR (auth_kind='mtls' AND api_token_id IS NULL AND mtls_cert_sha256 IS NOT NULL AND length(mtls_cert_sha256)=64)),
    CHECK(pairing_state<>'prepaired' OR (nonce_hash IS NOT NULL AND length(nonce_hash)=64 AND nonce_deadline_ms>0)),
    PRIMARY KEY(authority_id,target_id)
) STRICT;

CREATE TABLE IF NOT EXISTS replica_inbound (
    authority_id TEXT NOT NULL CHECK(length(authority_id) > 0),
    target_id TEXT NOT NULL CHECK(length(target_id) > 0),
    inbound_id TEXT NOT NULL CHECK(length(inbound_id) > 0),
    generation INTEGER NOT NULL CHECK(generation > 0),
    enable_epoch INTEGER NOT NULL CHECK(enable_epoch > 0),
    enabled INTEGER NOT NULL CHECK(enabled IN (0,1)),
    deleted INTEGER NOT NULL CHECK(deleted IN (0,1)),
    digest TEXT NOT NULL CHECK(length(digest) > 0),
    applied_generation INTEGER NOT NULL CHECK(applied_generation >= 0),
    runtime_status TEXT NOT NULL CHECK(runtime_status IN ('pending','ready','serving','denied')),
    content BLOB,
    local_inbound_id INTEGER CHECK(local_inbound_id > 0),
    CHECK(applied_generation<=generation),
    PRIMARY KEY(authority_id,target_id,inbound_id)
) STRICT;

CREATE TABLE IF NOT EXISTS replica_receipt (
    authority_id TEXT NOT NULL CHECK(length(authority_id) > 0),
    target_id TEXT NOT NULL CHECK(length(target_id) > 0),
    client_id TEXT NOT NULL CHECK(length(client_id) > 0),
    source_id TEXT NOT NULL CHECK(length(source_id) > 0),
    stream_id TEXT NOT NULL CHECK(length(stream_id) > 0),
    window INTEGER NOT NULL CHECK(window >= 0),
    seq INTEGER NOT NULL CHECK(seq >= 0),
    final INTEGER NOT NULL CHECK(final IN (0,1)),
    PRIMARY KEY(authority_id,target_id,client_id,source_id,stream_id,window)
) STRICT;

CREATE TABLE IF NOT EXISTS replica_link (
    authority_id TEXT NOT NULL CHECK(length(authority_id) > 0),
    target_id TEXT NOT NULL CHECK(length(target_id) > 0),
    inbound_id TEXT NOT NULL CHECK(length(inbound_id) > 0),
    client_id TEXT NOT NULL CHECK(length(client_id) > 0),
    generation INTEGER NOT NULL CHECK(generation > 0),
    removed INTEGER NOT NULL CHECK(removed IN (0,1)),
    grant_key TEXT NOT NULL CHECK(json_valid(grant_key)),
    lease_seq INTEGER NOT NULL CHECK(lease_seq >= 0),
    cutoff_ms INTEGER NOT NULL CHECK(cutoff_ms >= 0),
    issued_ms INTEGER NOT NULL CHECK(issued_ms >= 0),
    status TEXT NOT NULL CHECK(json_valid(status)),
    PRIMARY KEY(authority_id,target_id,inbound_id,client_id)
) STRICT;

CREATE TABLE IF NOT EXISTS replica_member (
    authority_id TEXT NOT NULL CHECK(length(authority_id) > 0),
    target_id TEXT NOT NULL CHECK(length(target_id) > 0),
    client_id TEXT NOT NULL CHECK(length(client_id) > 0),
    contract_id TEXT NOT NULL CHECK(length(contract_id) > 0),
    membership INTEGER NOT NULL CHECK(membership > 0),
    member_revision INTEGER NOT NULL CHECK(member_revision > 0),
    window INTEGER NOT NULL CHECK(window >= 0),
    period INTEGER NOT NULL CHECK(period > 0),
    spent INTEGER NOT NULL CHECK(spent >= 0),
    policy TEXT NOT NULL CHECK(json_valid(policy)),
    local_deny INTEGER NOT NULL CHECK(local_deny IN (0,1)),
    deny_reason TEXT NOT NULL DEFAULT '',
    PRIMARY KEY(authority_id,target_id,client_id)
) STRICT;

CREATE INDEX IF NOT EXISTS lifecycle_due ON lifecycle_contract(end_ms) WHERE deleted=0 AND end_ms>0;
CREATE INDEX IF NOT EXISTS lifecycle_members ON lifecycle_member(contract_id);
CREATE UNIQUE INDEX IF NOT EXISTS lifecycle_current_binding ON lifecycle_contract(kind,binding_id) WHERE deleted=0;

CREATE TRIGGER IF NOT EXISTS lifecycle_installation_immutable BEFORE UPDATE OF panel_id ON lifecycle_installation
BEGIN SELECT RAISE(ABORT,'immutable lifecycle identity or event'); END;
CREATE TRIGGER IF NOT EXISTS lifecycle_installation_retain BEFORE DELETE ON lifecycle_installation
BEGIN SELECT RAISE(ABORT,'retain lifecycle history'); END;

CREATE TRIGGER IF NOT EXISTS lifecycle_identity_immutable BEFORE UPDATE OF id, kind ON lifecycle_identity
BEGIN SELECT RAISE(ABORT,'immutable lifecycle identity or event'); END;
CREATE TRIGGER IF NOT EXISTS lifecycle_identity_retain BEFORE DELETE ON lifecycle_identity
BEGIN SELECT RAISE(ABORT,'retain lifecycle history'); END;

CREATE TRIGGER IF NOT EXISTS lifecycle_contract_immutable BEFORE UPDATE OF contract_id, binding_id, kind ON lifecycle_contract
BEGIN SELECT RAISE(ABORT,'immutable lifecycle identity or event'); END;
CREATE TRIGGER IF NOT EXISTS lifecycle_contract_no_reuse BEFORE UPDATE ON lifecycle_contract
WHEN OLD.deleted=1
BEGIN SELECT RAISE(ABORT,'retired lifecycle contract'); END;
CREATE TRIGGER IF NOT EXISTS lifecycle_contract_retain BEFORE DELETE ON lifecycle_contract
BEGIN SELECT RAISE(ABORT,'retain lifecycle history'); END;

CREATE TRIGGER IF NOT EXISTS lifecycle_member_immutable BEFORE UPDATE OF client_id ON lifecycle_member
BEGIN SELECT RAISE(ABORT,'immutable lifecycle identity or event'); END;
CREATE TRIGGER IF NOT EXISTS lifecycle_member_no_reuse BEFORE UPDATE ON lifecycle_member
WHEN OLD.deleted=1 OR (NEW.deleted=0 AND NEW.client_row_id<>OLD.client_row_id)
BEGIN SELECT RAISE(ABORT,'retired or rebound lifecycle member'); END;
CREATE TRIGGER IF NOT EXISTS lifecycle_member_retain BEFORE DELETE ON lifecycle_member
BEGIN SELECT RAISE(ABORT,'retain lifecycle history'); END;

CREATE TRIGGER IF NOT EXISTS lifecycle_event_immutable BEFORE UPDATE ON lifecycle_event
BEGIN SELECT RAISE(ABORT,'immutable lifecycle identity or event'); END;
CREATE TRIGGER IF NOT EXISTS lifecycle_event_retain BEFORE DELETE ON lifecycle_event
BEGIN SELECT RAISE(ABORT,'retain lifecycle history'); END;

CREATE TRIGGER IF NOT EXISTS lifecycle_no_reuse BEFORE UPDATE ON lifecycle_identity
WHEN OLD.retired=1 OR (NEW.retired=0 AND NEW.row_id<>OLD.row_id)
BEGIN SELECT RAISE(ABORT,'retired or rebound lifecycle identity'); END;

-- SQLite REPLACE can bypass DELETE triggers when recursive_triggers is off.
CREATE TRIGGER IF NOT EXISTS lifecycle_installation_insert BEFORE INSERT ON lifecycle_installation
WHEN EXISTS(SELECT 1 FROM lifecycle_installation)
BEGIN SELECT RAISE(ABORT,'immutable lifecycle installation'); END;

CREATE TRIGGER IF NOT EXISTS lifecycle_identity_insert BEFORE INSERT ON lifecycle_identity
WHEN EXISTS(SELECT 1 FROM lifecycle_identity WHERE id=NEW.id OR (kind=NEW.kind AND row_id=NEW.row_id))
BEGIN SELECT RAISE(ABORT,'immutable lifecycle identity'); END;

CREATE TRIGGER IF NOT EXISTS lifecycle_contract_insert BEFORE INSERT ON lifecycle_contract
WHEN EXISTS(SELECT 1 FROM lifecycle_contract WHERE contract_id=NEW.contract_id OR
    (kind=NEW.kind AND binding_id=NEW.binding_id AND deleted=0 AND NEW.deleted=0))
BEGIN SELECT RAISE(ABORT,'immutable lifecycle binding'); END;

CREATE TRIGGER IF NOT EXISTS lifecycle_member_insert BEFORE INSERT ON lifecycle_member
WHEN EXISTS(SELECT 1 FROM lifecycle_member WHERE client_id=NEW.client_id OR client_row_id=NEW.client_row_id)
BEGIN SELECT RAISE(ABORT,'immutable lifecycle member'); END;

CREATE TRIGGER IF NOT EXISTS lifecycle_event_insert BEFORE INSERT ON lifecycle_event
WHEN EXISTS(SELECT 1 FROM lifecycle_event WHERE authority_id=NEW.authority_id AND epoch=NEW.epoch AND command_id=NEW.command_id)
BEGIN SELECT RAISE(ABORT,'immutable lifecycle event'); END;

CREATE TRIGGER IF NOT EXISTS lifecycle_purchase_insert BEFORE INSERT ON lifecycle_event
WHEN NEW.old_period IS NOT NULL AND EXISTS(SELECT 1 FROM lifecycle_event WHERE contract_id=NEW.contract_id AND old_period=NEW.old_period)
BEGIN SELECT RAISE(ABORT,'duplicate lifecycle purchase'); END;

-- Actors stay in the private journal and stop sets, never in a public projection.
CREATE VIEW IF NOT EXISTS lifecycle_invalid_stops AS
WITH states(kind,id,revision,stops,parent) AS (
    SELECT 'contract',contract_id,revision,stops,kind='account' FROM lifecycle_contract
    UNION ALL
    SELECT 'member',client_id,member_revision,stops,0 FROM lifecycle_member
)
SELECT kind,states.id AS id FROM states,json_each(stops) AS entry
GROUP BY kind,states.id,entry.value->>'scope',entry.value->>'reason'
HAVING count(*)<>1 OR NOT coalesce(
    entry.type='object'
    AND (entry.value->>'scope'=kind OR (states.parent AND entry.value->>'scope'='parent'))
    AND entry.value->>'reason' IN ('migration_legacy','manual','account','truncated_catch_up','cap_exhausted','expiry','quota')
    AND json_type(entry.value,'$.actor')='text' AND length(trim(entry.value->>'actor'))>0
    AND json_type(entry.value,'$.since')='integer' AND entry.value->>'since' BETWEEN 1 AND revision
    AND CASE
        WHEN entry.value->>'reason'<>'quota' THEN (entry.value->>'window') IS NULL AND (entry.value->>'period') IS NULL
        WHEN NOT states.parent THEN json_type(entry.value,'$.window')='integer'
            AND entry.value->>'window' BETWEEN 0 AND 9223372036854775807 AND (entry.value->>'period') IS NULL
        ELSE json_type(entry.value,'$.period')='integer'
            AND entry.value->>'period' BETWEEN 1 AND 9223372036854775807 AND (entry.value->>'window') IS NULL
    END,0);

CREATE TRIGGER IF NOT EXISTS lifecycle_contract_stops_insert AFTER INSERT ON lifecycle_contract
WHEN EXISTS(SELECT 1 FROM lifecycle_invalid_stops WHERE kind='contract' AND id=NEW.contract_id)
BEGIN SELECT RAISE(ABORT,'invalid lifecycle stop set'); END;

CREATE TRIGGER IF NOT EXISTS lifecycle_contract_stops_update AFTER UPDATE ON lifecycle_contract
WHEN EXISTS(SELECT 1 FROM lifecycle_invalid_stops WHERE kind='contract' AND id=NEW.contract_id)
BEGIN SELECT RAISE(ABORT,'invalid lifecycle stop set'); END;

CREATE TRIGGER IF NOT EXISTS lifecycle_member_stops_insert AFTER INSERT ON lifecycle_member
WHEN EXISTS(SELECT 1 FROM lifecycle_invalid_stops WHERE kind='member' AND id=NEW.client_id)
BEGIN SELECT RAISE(ABORT,'invalid lifecycle stop set'); END;

CREATE TRIGGER IF NOT EXISTS lifecycle_member_stops_update AFTER UPDATE ON lifecycle_member
WHEN EXISTS(SELECT 1 FROM lifecycle_invalid_stops WHERE kind='member' AND id=NEW.client_id)
BEGIN SELECT RAISE(ABORT,'invalid lifecycle stop set'); END;

CREATE TABLE IF NOT EXISTS master_lease (
    target_id TEXT NOT NULL CHECK(length(target_id) > 0),
    inbound_id TEXT NOT NULL CHECK(length(inbound_id) > 0),
    client_id TEXT NOT NULL CHECK(length(client_id) > 0),
    grant_key TEXT NOT NULL CHECK(json_valid(grant_key)),
    lease_seq INTEGER NOT NULL CHECK(lease_seq > 0),
    issued_ms INTEGER NOT NULL CHECK(issued_ms > 0),
    until_ms INTEGER NOT NULL CHECK(until_ms > issued_ms),
    measurement_id TEXT NOT NULL CHECK(length(measurement_id) > 0),
    payload TEXT CHECK(payload IS NULL OR json_valid(payload)),
    acknowledged INTEGER NOT NULL CHECK(acknowledged IN (0,1)),
    PRIMARY KEY(target_id,inbound_id,client_id)
) STRICT;

CREATE TABLE IF NOT EXISTS master_peer (
    target_id TEXT NOT NULL CHECK(length(target_id) > 0),
    node_id INTEGER NOT NULL CHECK(node_id > 0),
    authority_id TEXT NOT NULL CHECK(length(authority_id) > 0),
    epoch INTEGER NOT NULL CHECK(epoch > 0),
    nonce_hash TEXT CHECK(nonce_hash IS NULL OR length(nonce_hash)=64),
    nonce_deadline_ms INTEGER NOT NULL CHECK(nonce_deadline_ms >= 0),
    enrolled INTEGER NOT NULL CHECK(enrolled IN (0,1)),
    PRIMARY KEY(target_id)
) STRICT;
