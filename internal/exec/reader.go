package exec

import (
	"context"
	"database/sql"
	"database/sql/driver"
)

// Reader runs a query on the driver's own connection under conn, past
// database/sql, and returns its rows, all of them read already. It returns false
// if it cannot, with nothing run, and the query then goes through database/sql,
// which also gives the error of a connection that is gone or a transaction that
// has ended.
//
// The rows use conn until they are closed, which calls release, if set. Without
// rows, release is not called.
type Reader func(
	ctx context.Context,
	conn *sql.Conn,
	inTx bool,
	release func() error,
	query string,
	args []any,
) (Rows, bool, error)

// LateTx is a transaction whose BEGIN is sent with its first statement, which spares
// a round trip. An error of the BEGIN is one of that statement.
type LateTx interface {
	Executor
	Commit() error
	Rollback() error
}

// LateStarter returns a LateTx on conn, which nothing else uses until it ends.
type LateStarter func(conn *sql.Conn) LateTx

type driverReader struct {
	reads func(driver.Driver) bool
	read  Reader
	start LateStarter
}

var readers []driverReader

// RegisterReader makes pools opened from now on, whose driver reads accepts, run
// their queries through read, and begin the transactions that can be late with start.
// Call it from an init function.
func RegisterReader(reads func(driver.Driver) bool, read Reader, start LateStarter) {
	readers = append(readers, driverReader{reads, read, start})
}

// ReadersOff keeps every query on database/sql, so that ant's own tests can run
// on both paths. Set it before a pool is opened.
var ReadersOff bool

// ReaderOf returns the Reader for db's driver, or nil.
func ReaderOf(db *sql.DB) Reader { return readerOf(db).read }

// LateStarterOf returns the LateStarter for db's driver, or nil.
func LateStarterOf(db *sql.DB) LateStarter { return readerOf(db).start }

func readerOf(db *sql.DB) driverReader {
	if db == nil || ReadersOff {
		return driverReader{}
	}

	for _, r := range readers {
		if r.reads(db.Driver()) {
			return r
		}
	}

	return driverReader{}
}

type streamingKey struct{}

// Streaming returns ctx for a query whose rows are handled as they arrive, which
// a Reader, holding all of them at once, must not run.
func Streaming(ctx context.Context) context.Context {
	return context.WithValue(ctx, streamingKey{}, true)
}

func (read Reader) skips(ctx context.Context) bool {
	return read == nil || ctx.Value(streamingKey{}) != nil
}

// InTx runs a query of the transaction open on conn, or returns false for
// database/sql to run it.
func (read Reader) InTx(
	ctx context.Context,
	conn *sql.Conn,
	query string,
	args []any,
) (Rows, bool, error) {
	if conn == nil || read.skips(ctx) {
		return nil, false, nil
	}

	return read(ctx, conn, true, nil, query, args)
}

// onPool runs a query on a connection of db, given back when the rows close.
func (read Reader) onPool(
	ctx context.Context,
	db *sql.DB,
	query string,
	args []any,
) (Rows, bool, error) {
	if read.skips(ctx) {
		return nil, false, nil
	}

	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, true, err
	}

	held := false

	defer func() {
		if !held {
			_ = conn.Close()
		}
	}()

	rows, ok, err := read(ctx, conn, false, conn.Close, query, args)
	held = ok && err == nil

	return rows, ok, err
}
