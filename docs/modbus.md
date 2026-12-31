# Modbus behavior

How the agent talks to devices, and which settings help with the difficult ones. The keys are described in
[Configuration](configuration.md).

- [Conformance](#conformance)
- [Retries](#retries)
- [Difficult devices](#difficult-devices)
- [End-of-run counters](#end-of-run-counters)

## Conformance

The agent follows the *MODBUS Application Protocol Specification* V1.1b3, the *MODBUS Messaging on TCP/IP Implementation Guide* V1.0b and, for `rtu_over_tcp`, the master rules of *MODBUS over Serial Line* V1.02:

- One request at a time per connection (`NumberMaxOfClientTransaction` is 1), with one connection for the whole run. Devices of the same config with the same address take turns instead of opening several connections.
- A reply is used only if it belongs to the request. Modbus TCP: transaction id, unit, function and size; replies with another transaction id are discarded and the agent keeps waiting until the timeout. RTU: unit, function, size and checksum; what is left from an earlier request is dropped before sending the next one.
- When the device closes the connection, the agent opens it again and repeats the read once; `timeout_retries` adds more tries.
- Limits: 125 registers or 2000 coils per read, addresses 0 to 65535, `slave_id` 0 to 255. `--check-config` rejects anything else, and a run skips those registers.
- `port` is 502 when omitted.

RTU frames carry no transaction id. A reply that arrives after its timeout can be taken for a later one only if unit, function and size are the same, so in `rtu_over_tcp` prefer a long timeout.

Not implemented: writing (the agent only reads), several requests in flight, and file, FIFO and diagnostic functions.

## Retries

A read is sent again, up to `timeout_retries` times, when:

- there is no reply in `timeout_ms`;
- the device closes the connection, also during a healthcheck probe. The agent opens it again;
- the checksum is wrong (`rtu_over_tcp`);
- the device answers with exception 6 (server busy) or 11 (no reply from the device behind the gateway).

Other exceptions are final: the device answered.

After three blocks in a row without reply, the next ones are tried once until the device answers again, so a device that
is off does not make the run much longer. Check that a whole run, with its retries, fits in the polling interval.

## Difficult devices

| What happens | Setting |
|---|---|
| The device loses many requests, above all when several clients poll it | A short `timeout_ms` with several `timeout_retries`. A lost request is never answered, so waiting longer does not help |
| A gateway closes most connections right after the first request, and serves the few that survive | Raise `timeout_retries` until one connection stays open, with `timeout_ms` above its slowest first reply |
| Reads of 124 or 125 registers time out or arrive cut, and shorter ones work: the device cannot send a reply longer than 255 bytes | `max_block_words: 120` |
| Values of `rtu_over_tcp` appear in the wrong register: RTU frames carry no transaction id, so a late reply can be taken for another one with the same unit, function and size | A long `timeout_ms` |

## End-of-run counters

`Total Modbus requests` and `Failed/timeout Modbus requests` count the reads made with functions 1, 3 and 4: healthcheck
probes, single registers, blocks and their retries. They do not count reads of discrete inputs (function 2), nor values.
