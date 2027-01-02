---
id: 347
title: "With pgxext, BEGIN goes with the first statement of a write"
area: performance
status: active
tags: [pgxext, pgx, postgres, transaction, round-trips, BEGIN, batch, SaveChanges, InsertMany, exec.LateTx]
issues: []
related: [226, 252, 267, 346]
changed_by: []
code: [dialect/postgres/pgxext/begin.go, internal/exec/reader.go, tx.go]
tests: [tests/conformance/transactions/late_begin_test.go]
---

# 347. With pgxext, BEGIN goes with the first statement of a write

**In short:** when ant opens a transaction for its own write, a program that imports `pgxext` sends the `BEGIN` and the first statement together, in one round trip.

## Decision

`SaveChanges`, and `InsertMany` with keys the database generates, need a transaction: ant checks what came back before it commits (decision 346). For one statement that was three round trips, `BEGIN`, the statement and `COMMIT`, and now it is two. An `InsertMany` of 100 rows beside the database took about 20% less time, and it is more over a network.

`database/sql` sends `BEGIN` on its own, so ant holds the connection, sends nothing at first, and gives pgx both as a batch. It ends such a transaction with a `COMMIT` or `ROLLBACK` of its own, with the checks pgx makes. One that ran no statement sends nothing at all.

**Only for a transaction of ant's own write, with no hooks.** `CurrentTx` gives the `*sql.Tx` of any other, which `database/sql` alone can make, and there is none here. So `Tx` and `Begin` are as before, and so is a write whose hooks run.

**The same values.** A batch does not let ant ask for the formats of the columns, and pgx picks others than its `database/sql` driver for some types, such as `uuid` and `numeric`. So a statement that returns rows runs the usual way first on each connection. If all of its columns come in the same format both ways, it goes with `BEGIN` from then on. A generated `uuid` key thus gains nothing.

**The same errors.** If PostgreSQL can't prepare the statement, neither it nor `BEGIN` ran. Ant then sends `BEGIN` alone and the statement after it, which fails as it always did.

**Where it stays apart:** with a tracer on the pgx connection, which has to see each statement; in pgx's modes for a connection pooler, which prepare nothing; and with `WithTxSetting`, which comes first.

Interceptors still see `BEGIN` before the statement (decision 226). It takes no time then, and an error it gets from the server is the statement's.

## Rejected

- **A list of statements prepared by ant**, which could ask for the formats. Each connection would hold most statements twice, and ant would have to know when they are stale.
- **Reading the other formats too.** Turning pgx's binary `numeric` or `interval` back into the text PostgreSQL sends is a second place for a value to change.
- **`Tx` as well**, with a `*sql.Tx` made once `CurrentTx` asks. By then the transaction may have begun, and a second `BEGIN` puts a warning in the server's log each time.
