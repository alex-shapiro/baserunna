# Brief: Isolate tenants that run metadata commands

Plan: `ISOLATION_PLAN.md`, milestone 2, last item.

## Problem

One lease holder runs every metadata command in the cluster. Its commit queue
is first in, first out. If one account sends commands faster than the lease
holder can commit them, every other account waits behind that backlog.

Affected commands include sign-in, database creation, and API key creation.
Node heartbeats use the same queue.

We measured one victim account that creates API keys while another account
floods the same route. The store latency was 30 ms. The test ran on one node.
It raised the rate limit to simulate the load that a larger cluster admits.

| Attacker load                 | Equivalent cluster | Victim median | Victim maximum |
| ----------------------------- | ------------------ | ------------- | -------------- |
| None                          | Any                | 32 ms         | 33 ms          |
| 1 account, 1,500 commands/s   | 3 nodes            | 52 ms         | 90 ms          |
| 1 account, 5,000 commands/s   | 10 nodes           | 71 ms         | 110 ms         |
| 1 account, 8,000 commands/s   | 16 nodes           | 7,490 ms      | 7,490 ms       |

Each node lets a user send 500 requests per second. The limit is not shared
across nodes, so the cluster limit grows with the node count. The lease holder
commits at most 256 commands per store write. At 30 ms per write, it commits at
most about 8,500 commands per second. A slower store reaches this limit with
fewer nodes.

## Necessity

Small clusters do not have this problem at default limits. Large clusters do.
One account can then delay all sign-ins by several seconds. Requests fail after
10 s. This breaks the tenant isolation goal in SPEC §1.

`TODO.md` has more urgent isolation problems. For example, a single tenant can
use all memory on a node today.

## Request

The plan asks for a fair queue. It uses the account as the key for
authenticated requests and the client IP address for unauthenticated requests.

- **The account key is necessary.** Existing limits do not stop the flood.
- **The IP address key is not necessary.** Sign-up, sign-in, email links, and
  Google sign-in already share a limit of 1 request per second for each IP
  address on each node. Password hashing slows sign-up and sign-in further.

## Approaches

1. **Do nothing.** Large clusters keep the problem.
2. **Limit the commands in progress for each account.** The lease holder runs at
   most 16 commands at a time for an account. More commands from that account
   wait in their own line until their deadline. Other accounts do not wait in
   that line. Node commands have no limit.
3. **Add a fair queue.** The lease holder has a fixed number of slots and gives
   them to accounts in turn.
4. **Lower the rate limit for metadata routes.** The limit still applies to each
   node, so the cluster limit still grows with the node count.

We measured the load that approach 2 permits. We limited the attacking client
to 16 commands in progress for each account. We did not build the limit.

| Attacker load                      | Victim median | Victim maximum |
| ---------------------------------- | ------------- | -------------- |
| 1 account, 16 commands at a time   | 55 ms         | 97 ms          |
| 20 accounts, 16 commands each      | 74 ms         | 86 ms          |
| 100 accounts, 16 commands each     | 316 ms        | 382 ms         |

Approach 2 is better than approach 3 for these reasons:

- SPEC §1 asks for a limit for each tenant. It does not ask for fair sharing.
- It needs no scheduler and no slots shared between accounts. A slow command
  delays only its own account.
- `TODO.md` already lists a starvation problem in our other fair scheduler, the
  event query scheduler.

Approach 3 is better in one case: many accounts attack together. Approach 2
lets the delay grow with the number of attacking accounts.

## Cost

- **New failure mode:** An account that sends too many commands at once gets
  `429` after 5 s. We chose `429` because the node retries a `503` internally
  until the deadline passes. The client then cannot tell if the command ran.
- **Lower burst speed:** In the test, 16 commands at a time gave one account
  about 180 commands per second.
- **New options:** None. The limit is a constant.
- **Size:** About 100 lines of code and 100 lines of tests. We estimate 250
  lines of code for approach 3.

## Verdict

Build something different: approach 2, without the IP address key.

The user approved this verdict.

## Related plans

`ISOLATION_PLAN.md`: milestone 3 moves metadata commands into a worker for the
system database. The limit moves with `Node::run_meta_local`.

## Review decisions

- Accepted: a user's own flood delays that user's sign-in. In a test, the user
  waited 4 s. The fix exempts one command that another limit already covers.
- Rejected: the limit can interrupt a database deletion after the node marks the
  data as deleted. This needs about 900 deletions at once from one user, and a
  later request finishes the deletion.
- Rejected: password changes, password resets, and session revocations wait
  behind the user's own flood. No test reproduced this. The user can retry a
  refused request. A fix needs a second limit.
- Rejected: account deletion, organization deletion, and session revocation can
  return `429` after some batches are applied. This needs more than one batch of
  rows and a flood from the same user. A retry finishes the work.
- Rejected: during a rolling upgrade, a new lease holder refuses sign-outs and
  database deletions from old nodes. The effect ends with the upgrade, and no
  data is lost. We do not support mixed versions yet.

## Results

We tested a flood of 10,000 commands from one account with 30 ms store latency.
Without the limit, the victim waited up to 730 ms. With the limit, the victim
waited at most 200 ms.

We built and then deleted code that held an account's slot until its commit
finished, even if the client disconnected. We could not make a test fail
without that code. Each command starts with a strong read, which waits for the
store write in progress. Clients that disconnect therefore cannot fill the
commit queue.
