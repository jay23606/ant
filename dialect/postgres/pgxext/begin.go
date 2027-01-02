package pgxext

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/skudra-go/ant/internal/exec"
)

// tx implements exec.LateTx. Its BEGIN goes to the server with its first
// statement, in one round trip, and one that runs none sends nothing.
//
// It has the connection to itself, but a context that ends rolls it back from
// another goroutine, so mu keeps that from coming before the first statement or
// between two others.
type tx struct {
	conn  *sql.Conn
	mu    sync.Mutex
	begun bool
	over  bool
}

func startLate(conn *sql.Conn) exec.LateTx { return &tx{conn: conn} }

func (t *tx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if err := t.refuses(ctx); err != nil {
		return nil, err
	}

	if !t.begun {
		var tag pgconn.CommandTag

		sent, err := t.first(
			ctx,
			query,
			args,
			false,
			func(_ *pgx.Conn, results pgx.BatchResults) (err error) {
				tag, err = results.Exec()

				return err
			},
		)

		switch {
		case err != nil:
			return nil, err
		case sent:
			return driver.RowsAffected(tag.RowsAffected()), nil
		}
	}

	return t.conn.ExecContext(ctx, query, args...)
}

func (t *tx) QueryContext(ctx context.Context, query string, args ...any) (exec.Rows, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if err := t.refuses(ctx); err != nil {
		return nil, err
	}

	first := !t.begun

	if first {
		var out *rows

		sent, err := t.first(
			ctx,
			query,
			args,
			true,
			func(c *pgx.Conn, results pgx.BatchResults) (err error) {
				from, err := results.Query()
				if err != nil {
					return err
				}

				out, err = collectFrom(c, from)
				if err != nil {
					return err
				}

				if !out.asDatabaseSQL() {
					return errFormats
				}

				return out.late
			},
		)

		switch {
		case err != nil:
			return nil, err
		case sent:
			out.conn = t.conn

			return out, nil
		}
	}

	found, ok, err := exec.Reader(read).InTx(ctx, t.conn, query, args)

	switch {
	case !ok:
		return t.conn.QueryContext(ctx, query, args...)
	case err != nil:
		return nil, err
	}

	if out, ok := found.(*rows); ok && first {
		t.learn(query, out)
	}

	return found, nil
}

// refuses returns why no statement can run with ctx, as database/sql gives it: a
// context that ended is the reason, and that it rolled back is what came of it.
func (t *tx) refuses(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	if t.over {
		return sql.ErrTxDone
	}

	return nil
}

// errFormats is the error of a statement whose columns changed their type since it
// last ran on the connection. It has run, so it can't be sent again.
var errFormats = errors.New("ant: the types of the statement's columns changed, run it again")

// first sends BEGIN and the transaction's first statement together, and reads what
// the statement returned. If it can't, it sends BEGIN alone and returns false, and
// the statement is still to run.
func (t *tx) first(
	ctx context.Context,
	query string,
	args []any,
	returns bool,
	result func(*pgx.Conn, pgx.BatchResults) error,
) (sent bool, failed error) {
	for _, arg := range args {
		if _, ok := arg.(sql.NamedArg); ok {
			return false, t.begin(ctx)
		}
	}

	err := conn(t.conn, func(c *pgx.Conn) error {
		known := knownOn(c)
		if !known.batches || returns && !known.returns[query] {
			return nil
		}

		batch := &pgx.Batch{}
		batch.Queue("begin")
		batch.Queue(query, args...)

		results := c.SendBatch(ctx, batch)

		_, err := results.Exec()
		if err == nil {
			err = result(c, results)
		}

		if closed := results.Close(); err == nil {
			err = closed
		}

		if err != nil {
			delete(known.returns, query)
		}

		// The server refused to prepare the statement, or its arguments can't be
		// encoded, so neither it nor BEGIN ran. Sent again after a BEGIN, it fails as
		// it always did, in a transaction that has failed with it.
		if err != nil && !c.IsClosed() && c.PgConn().TxStatus() == 'I' {
			return nil
		}

		sent, failed = true, err

		return nil
	})

	switch {
	case err != nil:
		return false, err
	case sent:
		t.begun = true

		return true, failed
	}

	return false, t.begin(ctx)
}

func (t *tx) begin(ctx context.Context) error {
	if _, err := t.conn.ExecContext(ctx, "begin"); err != nil {
		return err
	}

	t.begun = true

	return nil
}

// Commit commits as pgx's own transaction does: a server that rolled back instead,
// since a statement had failed, is an error, and a connection whose state is
// unknown is closed.
func (t *tx) Commit() error {
	return t.end("commit", func(tag pgconn.CommandTag) error {
		if tag.String() == "ROLLBACK" {
			return pgx.ErrTxCommitRollback
		}

		return nil
	})
}

func (t *tx) Rollback() error {
	return t.end("rollback", func(pgconn.CommandTag) error { return nil })
}

func (t *tx) end(statement string, check func(pgconn.CommandTag) error) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.over {
		return sql.ErrTxDone
	}

	t.over = true

	if !t.begun {
		return nil
	}

	err := conn(t.conn, func(c *pgx.Conn) error {
		// The end is always sent, as database/sql does for a transaction ant began.
		ctx := context.Background()

		tag, err := c.Exec(ctx, statement)
		if err != nil {
			if c.PgConn().TxStatus() != 'I' {
				_ = c.Close(ctx)
			}

			return err
		}

		return check(tag)
	})

	// The connection was gone already, and the transaction with it.
	if errors.Is(err, sql.ErrConnDone) {
		return sql.ErrTxDone
	}

	return err
}

// conn runs f on the pgx connection under from.
func conn(from *sql.Conn, f func(*pgx.Conn) error) error {
	return from.Raw(func(raw any) error {
		std, ok := raw.(*stdlib.Conn)
		if !ok {
			return fmt.Errorf("ant: the connection is %T, not pgx's", raw)
		}

		return f(std.Conn())
	})
}

// known is what is known of a connection.
type known struct {
	// batches says that statements can be sent together on it. They can't if a
	// tracer is to see each of them, and are not in the modes for a connection pooler,
	// where pgx prepares none.
	batches bool
	// returns holds the statements whose rows arrive in a batch as database/sql gets
	// them. A batch can't ask for the formats, and what a statement returns is known
	// once it ran.
	returns map[string]bool
}

const (
	knownKey = "ant"
	mostKeep = 512 // as many as pgx prepares
)

func knownOn(c *pgx.Conn) *known {
	data := c.PgConn().CustomData()

	if k, ok := data[knownKey].(*known); ok {
		return k
	}

	config := c.Config()
	k := &known{
		batches: config.Tracer == nil &&
			config.DefaultQueryExecMode == pgx.QueryExecModeCacheStatement &&
			config.StatementCacheCapacity > 0,
		returns: map[string]bool{},
	}
	data[knownKey] = k

	return k
}

// learn notes that query's rows can come in a batch, if they can.
func (t *tx) learn(query string, out *rows) {
	_ = conn(t.conn, func(c *pgx.Conn) error {
		k := knownOn(c)
		if !k.batches {
			return nil
		}

		for i := range out.columns {
			oid := out.columns[i].oid
			if c.TypeMap().FormatCodeForOID(oid) != formatOf(oid) {
				return nil
			}
		}

		if len(k.returns) >= mostKeep {
			clear(k.returns)
		}

		k.returns[query] = true

		return nil
	})
}

// asDatabaseSQL reports whether every column came in the format database/sql gets.
func (r *rows) asDatabaseSQL() bool {
	for i := range r.columns {
		if r.columns[i].format != formatOf(r.columns[i].oid) {
			return false
		}
	}

	return true
}

// formatOf is the format pgx's database/sql driver asks for a type in.
func formatOf(oid uint32) int16 {
	if format, ok := resultFormats[oid]; ok {
		return format
	}

	return pgtype.TextFormatCode
}
