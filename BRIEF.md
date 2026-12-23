# Brief: parse transactional event rows one at a time

Planned work: milestone 1 of `ISOLATION_PLAN.md`.

## Problem

A user can crash a node with a single `/txn` request. A 32 MiB body with an `insert_events` operation uses up to 87 times its size in memory. The crash affects all tenants on the node. The user can cause it by accident with a large batch of small events.

The memory is not necessary. We measured the extra memory of the parser on 32 MiB bodies:

| Row | Now | One row at a time, in the engine format |
| --- | --- | --- |
| Event with 10 properties | 4.6x | 1.1x |
| Event with 3 fields | 12.5x | 1.3x |
| `{"event":"x"}` | 54x | 3x |
| `{"a":1}`, an unknown column | 87x | 0x |

There are three causes:

- `serde_json` allocates a tree node with space for 11 fields for each row.
- The `op` tag makes serde build a generic copy of the operation before the final value.
- The server checks the limit of 100,000 rows after it parses all rows.

## Necessity

`TODO.md` lists this problem as a blocker. If we do nothing, a single user can stop a node in a cluster of any size. Process isolation (milestone 3) limits the damage to the tenant, but large valid requests would still fail.

## Request

The request is the real problem. The bulk insert route has a different cause: its buffer and its flush. A different PR fixes that route.

## Precedent

ClickHouse parses inserted rows directly into columns and does not build a document tree. We do the same with the row format of the engine.

## Cost

- Users learn no new concepts or options.
- The server finds an invalid row when it runs the operation, not when it reads the body. The response is still `400`.
- If a transaction conflicts and runs again, the server parses the rows again.

## Size

About 120 lines of code, without tests.

## Design

The API type for `insert_events` keeps `rows` as JSON text. The storage crate parses, validates, and encodes a row before it reads the next row. It stops at the row limit or the transaction size limit.

Other approaches:

- **Lower the body limit.** A limit that makes 87x safe rejects ordinary requests.
- **Use borrowed maps.** We measured 60x for `{"a":1}`. The map uses the memory, not the strings.
- **Send large inserts only to the bulk route.** Users then lose atomic inserts of events with other writes.
- **Reserve memory for 87x the body size.** The node then accepts few requests at the same time.

## Result

We measured `/txn` bodies through the whole server.

| Request | Before | After |
| --- | --- | --- |
| 32 MiB of rows with an unknown column, rejected | 2,788 MiB | 32 MiB |
| 32 MiB of `{"event":"x"}`, rejected | 1,714 MiB | 32 MiB |
| 4 MiB of small events, committed | 155 MiB | 113 MiB |

The commit uses most of the remaining memory: about 1.7 KiB for each event. The limits of 100,000 events and 16 MiB for each transaction cap this memory. `TODO.md` records it. This branch does not change the commit.

## Verdict

Build it.
