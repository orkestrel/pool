# Pool

How does `Pool` transition across `unstarted`, `idle`, `leased`, `spent`, and `destroyed` lifecycle states across acquisition, release, drain, eviction, and disposal events?

## Reading

- Each row matches the pool's observable lifecycle state (`from`) and the incoming operation or loss `event`.
- A blank condition cell imposes no restriction on that column; `|` matches any listed scalar value.
- `holds` rows describe implemented behavior verified against `'ruled'` and `'today'`.
- `destroyed` is terminal: once entered, every operation keeps the pool in `destroyed`.

## Axes

| column  | part      | from                                                                                                                                                          |
| ------- | --------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| from    | condition | Pool lifecycle state before the event (`unstarted`, `idle`, `leased`, `spent`, `destroyed`)                                                                   |
| event   | condition | Lifecycle operation or loss trigger (`start`, `acquireValid`, `acquireInvalid`, `acquireAborted`, `release`, `clear`, `tokenDestroy`, `watchLoss`, `destroy`) |
| to      | outcome   | Pool lifecycle state after the event (`unstarted`, `idle`, `leased`, `spent`, `destroyed`)                                                                    |
| outcome | outcome   | Operation result (`resolved`, `leased`, `queued`, `rejectedCreate`, `rejectedDestroyed`, `rejectedAbort`, `noOp`)                                             |

## Transitions

| id      | from                                              | event                                                              | to        | outcome           | why                                                                                      | state | today |
| ------- | ------------------------------------------------- | ------------------------------------------------------------------ | --------- | ----------------- | ---------------------------------------------------------------------------------------- | ----- | ----- |
| pool-1  | unstarted                                         | start                                                              | idle      | resolved          | While unstarted, calling start warms the floor and moves to idle.                        | holds |       |
| pool-2  | unstarted                                         | acquireValid \| acquireInvalid                                     | unstarted | queued            | While unstarted, acquire queues the waiter without creating before start.                | holds |       |
| pool-3  | unstarted                                         | acquireAborted                                                     | unstarted | rejectedAbort     | While unstarted, an aborted signal rejects acquire with the caller reason.               | holds |       |
| pool-4  | idle                                              | acquireAborted                                                     | idle      | rejectedAbort     | While idle, an aborted signal rejects acquire with the caller reason.                    | holds |       |
| pool-5  | leased                                            | acquireAborted                                                     | leased    | rejectedAbort     | While leased, an aborted signal rejects acquire with the caller reason.                  | holds |       |
| pool-6  | spent                                             | acquireAborted                                                     | spent     | rejectedAbort     | While spent, an aborted signal rejects acquire with the caller reason.                   | holds |       |
| pool-7  | unstarted                                         | release \| tokenDestroy \| watchLoss                               | unstarted | noOp              | While unstarted, release, token disposal, and watch loss have no record to act on.       | holds |       |
| pool-8  | unstarted                                         | clear                                                              | unstarted | resolved          | While unstarted, clear drains zero idle records and resolves immediately.                | holds |       |
| pool-9  | idle                                              | start                                                              | idle      | resolved          | While idle, calling start is idempotent and keeps the warm record.                       | holds |       |
| pool-10 | idle                                              | acquireValid                                                       | leased    | leased            | While idle, acquire validates the warm record and grants a lease.                        | holds |       |
| pool-11 | idle                                              | acquireInvalid                                                     | spent     | rejectedCreate    | While idle, failed validation evicts the record, exhausts restarts, and rejects acquire. | holds |       |
| pool-12 | idle                                              | release \| tokenDestroy                                            | idle      | noOp              | While idle, repeating release or token disposal on an ended lease is a no-op.            | holds |       |
| pool-13 | idle                                              | clear                                                              | idle      | resolved          | While idle, clear drains the idle record without a strike and refills the floor.         | holds |       |
| pool-14 | idle                                              | watchLoss                                                          | spent     | resolved          | While idle, watch loss evicts the unleased record and exhausts the restart budget.       | holds |       |
| pool-15 | leased                                            | start                                                              | leased    | resolved          | While leased, calling start sees the live floor record and resolves.                     | holds |       |
| pool-16 | leased                                            | acquireValid \| acquireInvalid                                     | leased    | queued            | While leased at capacity, acquire queues the waiter until the lease ends.                | holds |       |
| pool-17 | leased                                            | release                                                            | idle      | resolved          | While leased, releasing the token recycles the healthy record to idle.                   | holds |       |
| pool-18 | leased                                            | clear                                                              | leased    | resolved          | While leased, clear finds zero idle records and leaves the active lease intact.          | holds |       |
| pool-19 | leased                                            | tokenDestroy \| watchLoss                                          | idle      | resolved          | While leased, token disposal or watch loss evicts the record and earns an owed refill.   | holds |       |
| pool-20 | spent                                             | start                                                              | idle      | resolved          | While spent, calling start resets the strike count and refills the warm floor.           | holds |       |
| pool-21 | spent                                             | acquireValid \| acquireInvalid                                     | spent     | rejectedCreate    | While spent, acquire rejects immediately with a create error.                            | holds |       |
| pool-22 | spent                                             | release \| tokenDestroy \| watchLoss                               | spent     | noOp              | While spent, release, token disposal, and watch loss are no-ops with zero records.       | holds |       |
| pool-23 | spent                                             | clear                                                              | spent     | resolved          | While spent, clear resolves with zero idle records and skips refill.                     | holds |       |
| pool-24 | unstarted \| idle \| leased \| spent \| destroyed | destroy                                                            | destroyed | resolved          | From any state, calling destroy tears down the pool and ends in destroyed.               | holds |       |
| pool-25 | destroyed                                         | start \| acquireValid \| acquireInvalid \| acquireAborted \| clear | destroyed | rejectedDestroyed | Once destroyed, start, acquire, and clear reject with a destroyed error.                 | holds |       |
| pool-26 | destroyed                                         | release \| tokenDestroy \| watchLoss                               | destroyed | noOp              | Once destroyed, release, token disposal, and watch loss remain no-ops.                   | holds |       |
