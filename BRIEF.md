# Limit the memory of parsed JSON bodies

- **Problem:** One tenant can stop a node that other tenants use. A 32 MiB body of
  small JSON objects uses about 1.7 GiB after the server parses it. The node memory
  budget is 768 MiB.
- **Necessity:** The problem stays if we do nothing. A few requests are sufficient.
  `TODO.md` lists it as a blocker.
- **Request:** The plan is to parse the body in small steps. The real need is a
  limit on memory for each request.
- **Precedent:** Elasticsearch limits request memory with circuit breakers. They
  reject a request before it uses too much memory.
- **Cost:** One new limit and one new reason for a 413 response. Some requests with
  very many small JSON values stop working.
- **Size:** About 30 lines of production code, plus tests.
- **Verdict:** Build something different. Reject a body before parsing if its
  estimated memory is more than 128 MiB.

## Design

The server already scans each JSON body before it parses the body. A similar scan
counts objects, arrays, and commas, and estimates the memory of the parsed body.
The limit applies to `/txn`, row inserts, stream appends, and other JSON routes.
It does not count the rows of `insert_events`, which the server keeps as text.

Measured on 4 MiB bodies, as multiples of the body size:

| Body                          | Actual | Estimate |
| ----------------------------- | ------ | -------- |
| One row of `{"a":1}` objects  | 100.1  | 93.5     |
| One row of integers           | 81.0   | 51.0     |
| Rows with 7 typical columns   | 5.0    | 7.6      |
| Records `{"json":{"a":1}}`    | 51.2   | 82.2     |

## Result

- The user approved the limit and the loss of some very large batches.
- The largest measured heap growth for an accepted body was 264 MiB for the
  parser and 399 MiB for a full row insert. Without the limit, the parser used
  about 1.7 GiB. Rejected bodies used no extra memory.
- These batches still work: 10,000 rows of 50 integer columns, 100,000 records of
  `{"json":{"a":1}}`, and 100,000 transactional events of 10 columns.
- The production change is about 80 lines, not 30. The extra lines leave out the
  `insert_events` rows from the estimate and return `413` instead of `400`. The
  design is still smaller than the alternative.
- An append of 100,000 records of `{"json":{"a":1,"b":2}}` is over the limit. The
  client can split it or send NDJSON.
- This change does not limit the total for concurrent requests. `TODO.md` keeps
  that work. The plan is in `ISOLATION_PLAN.md`.

## Rejected: parse one operation at a time

This design keeps rows and records as text until the server executes each one. It
uses the least memory and rejects no valid request. It needs new handling for each
operation, a new limit for each row, and changes to the public `Op` type. The
estimated size is 150 to 250 lines. It does not protect the other JSON routes.

## Review decisions

- Accepted: NDJSON and text appends stored all lines before the record limit.
  A 16 MiB body used 1,032 MiB. `parse_lines` now stops at the limit.
- Accepted: JSON appends of small records can reach the memory limit before the
  record limit. `SPEC.md` now states this.
