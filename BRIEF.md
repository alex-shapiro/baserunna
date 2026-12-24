# Limit the memory of JSON request bodies

- **Problem:** One tenant can stop a node that other tenants use. A 32 MiB body of
  small JSON objects used about 1.7 GiB. The node memory budget is 768 MiB.
- **Necessity:** A few requests are sufficient. `TODO.md` lists it as a blocker.
- **Request:** The server parses JSON into trees of maps that it does not need.
- **Precedent:** PostgreSQL validates a `json` value and stores its text.
- **Cost:** Each candidate has a different cost. The contest compares them.
- **Size:** At most 250 net lines of production code. PR #33 has about 320.
- **Verdict:** Build it, but not as PR #33 does. That design has duplicate types, a
  custom deserializer, and a heuristic memory estimate.

## Contest

The choice depends on memory use and on the code that each design needs. Reasoning did
not settle it. The user asked for the contest.

### Candidates

1. **Keep the format.** An operation stays `{"op":"insert_row","table":...}`. The
   candidate starts from PR #33 and can change everything else.
2. **Change the format.** An operation becomes `{"insert_row":{"table":...}}`. The
   derived deserializer can then keep JSON text. JSON fields stay as text until the
   server runs the operation.
3. **Do less.** The candidate starts from `main`, keeps the parser, and limits the size
   of JSON requests.

### Pass or fail

A candidate must meet all of these conditions. The harness is the same for each
candidate, except for a constant that selects the operation format.

- **Memory:** A single request uses at most 384 MiB. This is half of the node budget.
- **Normal use:** The server accepts each request that the harness marks as valid.
- **Speed:** The median time of each typical request is at most 5 ms more than on `main`.
- **Correctness:** The full test suite passes. An invalid request returns a `4xx`
  status, and an unknown field returns an error.

### Choice between candidates that pass

A different agent judges the candidates in this order:

1. The behavior is easy to explain, and does not surprise a user.
2. The code has the fewest mechanisms: custom serializers, duplicate types, estimates,
   and helper functions.
3. The code has the fewest net lines of production code.

### Results that make each candidate win

- **Keep the format** wins if its production code is at most 100 net lines larger than
  the code of candidate 2, with no duplicate operation types. A format change that
  breaks each client is then not worth its cost.
- **Change the format** wins if it passes, and candidate 1 needs duplicate operation
  types, a custom deserializer for operations, or more than 100 additional lines.
- **Do less** wins if it passes. It is the smallest change. It loses if its limits
  reject a request that the harness marks as valid.
