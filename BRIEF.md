# Keep rows and records as JSON text

- **Problem:** One tenant can stop a node that other tenants use. A 32 MiB body of
  small JSON objects used about 1.7 GiB. The node memory budget is 768 MiB.
- **Necessity:** A few requests are sufficient. `TODO.md` lists it as a blocker.
- **Request:** The server parsed rows and records into trees of maps, and then
  wrote the trees back as text or typed columns. The trees were not necessary.
- **Precedent:** PostgreSQL validates a `json` value and stores its text.
- **Cost:** One small dependency (`serde-transcode`) and one new `Datum` variant.
- **Size:** About 320 lines of production code.
- **Verdict:** Build it. The user approved this design in place of a limit alone.

## Design

- `json::compact` validates JSON text and removes whitespace in one pass. It
  accepts the same text as the tree parser. In a test, it was 7 times faster.
- The server handles one row or record at a time. It reads each row value into the
  type of its column. A JSON column stays as text (`Datum::JsonText`).
- A stored JSON column also stays as text until a filter or a response needs it.
  Event tables parse it immediately because they flatten it into columns.
- Keys, filters, and queries need a parsed value. The server estimates the
  memory for these fields and rejects a body above 128 MiB.

## Results

| Request                              | Before    | After   |
| ------------------------------------ | --------- | ------- |
| 15 MiB row of `{"a":1}` in `/txn`    | see below | 45 MiB  |
| Upsert over a stored 15 MiB row      | 1,281 MiB | 60 MiB  |
| 14 MiB of JSON records               | see below | 45 MiB  |
| Largest key or filter that is parsed | no limit  | 264 MiB |

Before this branch, a 32 MiB `insert_row` used 1,746 MiB and a 32 MiB `append` used
1,705 MiB.

## Behavior changes

- Stored JSON keeps the key order of the client. Reads still sort keys until the
  read change.
- The server stores duplicate keys. A read returns the last value, as before.
- NDJSON appends now reject text that the server cannot read back, such as `1e400`.
- NDJSON and text appends stop at 100,000 records before they store more lines.

## Not in this branch

- Reads still build trees. A read of one 15 MiB row used 2,498 MiB. See `TODO.md`.
- No limit applies to the total for concurrent requests. See `TODO.md` and
  `ISOLATION_PLAN.md`.

## Review decisions

- Accepted: a filter parsed a JSON column for each comparison, and one tenant blocked
  another for 25.7 s in a test. This breaks tenant isolation. The filter now parses
  each column at most once for each row.
- Accepted: the parse limit rejected updates that worked before. A test inserted a
  2 MiB array of small objects, but an update to the same value returned `413`. The
  `set` field is now text.
- Accepted: this branch stored rows with a key that `serde_json` reserves, and then
  panicked on each read of the row. The server now rejects the key in rows and records.
- Rejected: event tables have a similar error with that key, also on `main`. The key
  does not occur in normal use, and this branch did not cause the error.
- Rejected: `SPEC.md` does not state a rule for duplicate keys. Users see no change
  until the read change. `TODO.md` lists the decision there.
- Rejected: state in the first lines of this brief that reads are not covered. The
  brief already lists this below.
- Rejected: decrease the parse limit from 128 MiB to 64 MiB. Six concurrent requests
  can then use the node budget instead of three. `TODO.md` lists the real fix.
- Rejected: the server accepts values with 125 to 127 nested levels, and `serde_json`
  clients cannot parse the response. Values this deep are not normal use.
- Rejected as out of scope: a stored `null` becomes the column default, and can then
  corrupt a unique index. This bug is on `main` and is now a blocker in `TODO.md`.

## Rejected: only limit the estimated memory

The first version of this branch rejected bodies above an estimate of 128 MiB. It
rejected valid batches, such as a 2.2 MiB append of 100,000 records, and still used
up to 399 MiB for an accepted row insert.
