-- Readings contract: the tables the postgres_readings output writes to.
--
-- One row per subdevice (a Modbus slave), timestamp and series. The output
-- checks the table when it starts:
--   * required: the six key columns, payload, and a primary key or unique
--     index on exactly (source, plant, device, subdevice, ts, record_key);
--   * optional: protocol, tags, raw, collector_version, map_hash and
--     ingested_at; a missing one is skipped with a warning;
--   * any other column must be nullable or have a default.
-- Schema and table names are configurable (schema, table, maps_table); these
-- are the defaults.

CREATE SCHEMA IF NOT EXISTS bronze;

CREATE TABLE bronze.readings (
  source            text        NOT NULL, -- data stream: the config's top-level "source"
  plant             text        NOT NULL,
  device            text        NOT NULL, -- endpoint polled (device name)
  subdevice         text        NOT NULL, -- entity inside it (slave name); '' when none
  ts                timestamptz NOT NULL, -- time the values refer to (UTC)
  record_key        text        NOT NULL, -- series within the subdevice: hash of its identity tags
  protocol          text,                 -- modbus_tcp, modbus_rtu_over_tcp
  tags              jsonb,                -- series tags, e.g. {"plant": "...", "module_number": "5"}
  payload           jsonb       NOT NULL, -- {"fields": {name: value}, "meta": {"slave_id": n}}
  raw               bytea,                -- bytes read from the device, format below
  collector_version text,                 -- agent version, e.g. v1.1.0-0-gdef1234
  map_hash          text,                 -- register map that decoded the row, see bronze.maps
  ingested_at       timestamptz NOT NULL DEFAULT now(), -- last write or correction
  PRIMARY KEY (source, plant, device, subdevice, ts, record_key)
);

-- Register maps referenced by readings.map_hash, written once per new hash.
-- content is the map the hash was computed from: map_hash = 'm1:' || hex of
-- the first 16 bytes of sha256 over the agent's compact JSON. jsonb reorders
-- keys, so compare maps as values, not by hashing content::text again.
CREATE TABLE bronze.maps (
  map_hash   text        PRIMARY KEY,
  source     text        NOT NULL,
  content    jsonb       NOT NULL,
  first_seen timestamptz NOT NULL DEFAULT now()
);

-- raw, format 1 (first byte 0x01), all integers big-endian, repeated per block
-- read from the device:
--   u8 function code | u16 start address (after the slave offset)
--   | u16 quantity (registers or coils) | u16 data length | data bytes
--
-- The table can also be partitioned, for example by source and then by year;
-- the primary key then includes the partition columns, as it already does:
--
--   CREATE TABLE bronze.readings (...) PARTITION BY LIST (source);
--   CREATE TABLE bronze.readings__logger_3000 PARTITION OF bronze.readings
--     FOR VALUES IN ('logger_3000') PARTITION BY RANGE (ts);
--   CREATE TABLE bronze.readings__logger_3000__2026 PARTITION OF bronze.readings__logger_3000
--     FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');
