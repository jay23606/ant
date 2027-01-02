package transactions

import (
	"context"
	"database/sql"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"

	"github.com/skudra-go/ant"
	"github.com/skudra-go/ant/internal/exec"
	"github.com/skudra-go/ant/internal/testdb"
)

// Crate is a row whose key the database generates.
type Crate struct {
	ID     int64
	Name   string
	Weight int
}

// Crates is Crate's probe.
var Crates = ant.Fields[Crate]()

func (Crate) Configure(b *ant.ModelBuilder[Crate]) {
	b.Table("conf_crates")
	b.Check("crate_weight_not_negative", "weight >= 0")
}

type CrateDB struct {
	ant.Context
	Crates ant.Table[Crate]
}

// trips counts what pgx sends, each of which waits for the server's answer.
type trips struct {
	net.Conn
	sent *atomic.Int64
}

func (c trips) Write(b []byte) (int, error) {
	c.sent.Add(1)

	return c.Conn.Write(b)
}

// openCrates opens target on one connection, and returns what counts its round
// trips since it was last called.
func openCrates(
	t *testing.T,
	target testdb.Target,
	configure func(*pgx.ConnConfig),
	options ...ant.Option,
) (*CrateDB, func() int64) {
	t.Helper()

	config, err := pgx.ParseConfig(target.DSN)
	require.NoError(t, err)

	if configure != nil {
		configure(config)
	}

	sent := new(atomic.Int64)
	dial := config.DialFunc
	config.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}

		return trips{conn, sent}, nil
	}

	pool := stdlib.OpenDB(
		*config,
		stdlib.OptionShouldPing(
			func(context.Context, stdlib.ShouldPingParams) bool { return false },
		),
	)
	pool.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = pool.Close() })

	db, err := ant.Wrap[CrateDB](target.Dialect, pool, options...)
	require.NoError(t, err)
	require.NoError(t, db.EnsureCreated(t.Context()))

	return db, func() int64 { return sent.Swap(0) }
}

func crates(n int) []*Crate {
	out := make([]*Crate, n)

	for i := range out {
		out[i] = &Crate{Name: "crate", Weight: i}
	}

	return out
}

// onPgx runs f on PostgreSQL, unless this run keeps ant on database/sql.
func onPgx(t *testing.T, f func(*testing.T, testdb.Target)) {
	t.Helper()

	if exec.ReadersOff {
		t.Skip("pgxext is off")
	}

	testdb.ForOnly(t, []string{"postgres"}, f)
}

// With pgxext, the BEGIN of a transaction ant opens for its own write goes with the
// first statement, once the connection knows it.
func TestBeginGoesWithTheFirstStatement(t *testing.T) {
	onPgx(t, func(t *testing.T, target testdb.Target) {
		ctx := t.Context()
		db, sent := openCrates(t, target, nil)

		insert := func() {
			rows := crates(3)
			n, err := db.Crates.InsertMany(ctx, rows)
			require.NoError(t, err)
			require.EqualValues(t, 3, n)
			require.NotZero(t, rows[2].ID)
		}

		insert()
		insert()
		sent()
		insert()
		require.EqualValues(t, 2, sent(), "BEGIN with the INSERT, and COMMIT")

		save := func() {
			session := ant.Session(db)
			rows, err := session.Crates.Where(ant.Eq(&Crates.Weight, 0)).Limit(2).All(ctx)
			require.NoError(t, err)
			require.Len(t, rows, 2)

			rows[0].Name += "!"
			rows[1].Name += "?"

			sent()
			require.NoError(t, session.SaveChanges(ctx))
		}

		save()
		save()
		require.EqualValues(t, 2, sent(), "BEGIN with the UPDATE, and COMMIT")
	})
}

// A first statement that fails leaves nothing behind, and the connection usable,
// whether the server refuses it before it runs or while it does.
func TestAFailedFirstStatementRollsBack(t *testing.T) {
	onPgx(t, func(t *testing.T, target testdb.Target) {
		ctx := t.Context()
		db, _ := openCrates(t, target, nil)

		for range 3 {
			_, err := db.Crates.InsertMany(ctx, crates(3))
			require.NoError(t, err)

			bad := crates(3)
			bad[2].Weight = -1
			_, err = db.Crates.InsertMany(ctx, bad)
			require.True(t, ant.IsCheckViolation(err), "%v", err)
			require.Zero(t, bad[0].ID)
		}

		n, err := db.Crates.Count(ctx)
		require.NoError(t, err)
		require.EqualValues(t, 9, n)

		// The columns changed under the prepared statement.
		_, err = db.DB().ExecContext(ctx, `ALTER TABLE conf_crates ALTER COLUMN id TYPE int`)
		require.NoError(t, err)

		for range 3 {
			if _, err = db.Crates.InsertMany(ctx, crates(3)); err == nil {
				break
			}

			require.True(t, ant.IsRetryable(err), "%v", err)
		}

		require.NoError(t, err)

		session := ant.Session(db)
		rows, err := session.Crates.Limit(2).All(ctx)
		require.NoError(t, err)

		_, err = db.DB().ExecContext(ctx, `ALTER TABLE conf_crates DROP COLUMN name`)
		require.NoError(t, err)

		// PostgreSQL doesn't prepare this one. Its error is what it is without a batch.
		rows[0].Name, rows[1].Name = "a", "b"
		err = session.SaveChanges(ctx)
		require.ErrorContains(t, err, `column "name"`)
		require.NotContains(t, err.Error(), "batch")

		for range 3 {
			_, err = db.Crates.InsertMany(ctx, crates(3))
			require.Error(t, err)
		}

		var left int64
		require.NoError(
			t,
			db.DB().QueryRowContext(ctx, `SELECT count(*) FROM conf_crates`).Scan(&left),
		)

		require.EqualValues(t, 12, left)
	})
}

// quiet is a tracer. One that is set has to see each statement, so none are sent
// together.
type quiet struct{ seen []string }

func (q *quiet) TraceQueryStart(
	ctx context.Context,
	_ *pgx.Conn,
	data pgx.TraceQueryStartData,
) context.Context {
	q.seen = append(q.seen, data.SQL)

	return ctx
}

func (*quiet) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestBeginGoesAloneWhereItMust(t *testing.T) {
	onPgx(t, func(t *testing.T, target testdb.Target) {
		ctx := t.Context()
		tracer := &quiet{}

		for name, test := range map[string]struct {
			configure func(*pgx.ConnConfig)
			options   []ant.Option
			trips     int64
		}{
			"a tracer": {
				configure: func(c *pgx.ConnConfig) { c.Tracer = tracer },
				trips:     3,
			},
			"the simple protocol": {
				configure: func(c *pgx.ConnConfig) {
					c.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
				},
				trips: 3,
			},
			"no statement cache": {
				configure: func(c *pgx.ConnConfig) {
					c.DefaultQueryExecMode = pgx.QueryExecModeExec
				},
				trips: 3,
			},
			"a setting": {
				options: []ant.Option{
					ant.WithTxSetting(
						"app.crate",
						func(context.Context) (string, error) { return "1", nil },
					),
				},
				trips: 4,
			},
		} {
			t.Run(name, func(t *testing.T) {
				db, sent := openCrates(t, target, test.configure, test.options...)

				for range 3 {
					sent()

					rows := crates(2)
					_, err := db.Crates.InsertMany(ctx, rows)
					require.NoError(t, err)
					require.NotZero(t, rows[1].ID)
				}

				require.Equal(t, test.trips, sent())
			})
		}

		require.Contains(t, tracer.seen, "begin")
		require.Contains(t, tracer.seen, "commit")
	})
}

// A context that ends while the first statement runs takes the transaction with
// it, and the pool goes on.
func TestACanceledFirstStatementRollsBack(t *testing.T) {
	onPgx(t, func(t *testing.T, target testdb.Target) {
		ctx := t.Context()
		db, _ := openCrates(t, target, nil)

		for range 2 {
			_, err := db.Crates.InsertMany(ctx, crates(2))
			require.NoError(t, err)
		}

		other, err := sql.Open("pgx", target.DSN)
		require.NoError(t, err)

		defer other.Close()

		lock, err := other.BeginTx(ctx, nil)
		require.NoError(t, err)

		defer func() { _ = lock.Rollback() }()

		_, err = lock.ExecContext(ctx, `LOCK TABLE conf_crates IN ACCESS EXCLUSIVE MODE`)
		require.NoError(t, err)

		short, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)

		go func() {
			_, err := db.Crates.InsertMany(short, crates(2))
			done <- err
		}()

		require.Eventually(
			t,
			func() bool {
				var waiting bool

				err := other.QueryRowContext(
					ctx,
					`SELECT EXISTS (SELECT FROM pg_locks
					WHERE NOT granted AND relation = 'conf_crates'::regclass)`,
				).Scan(&waiting)

				return err == nil && waiting
			},
			10*time.Second,
			10*time.Millisecond,
		)

		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
		require.NoError(t, lock.Rollback())

		_, err = db.Crates.InsertMany(ctx, crates(2))
		require.NoError(t, err)

		n, err := db.Crates.Count(ctx)
		require.NoError(t, err)
		require.EqualValues(t, 6, n)
	})
}

// A statement an interceptor stops was never sent, and neither is its BEGIN.
func TestAStoppedFirstStatementSendsNothing(t *testing.T) {
	onPgx(t, func(t *testing.T, target testdb.Target) {
		stop := &stopper{}
		db, sent := openCrates(t, target, nil, ant.WithInterceptor(stop))

		stop.on = true

		sent()

		_, err := db.Crates.InsertMany(t.Context(), crates(2))
		require.ErrorIs(t, err, errStopped)
		require.Zero(t, sent())
		require.Equal(t, []string{"BEGIN", "ROLLBACK"}, stop.ended)
	})
}

var errStopped = errors.New("stopped")

type stopper struct {
	on    bool
	ended []string
}

func (s *stopper) Before(ctx context.Context, st *ant.Statement) (context.Context, error) {
	if s.on && st.SQL != "BEGIN" && st.SQL != "ROLLBACK" {
		return ctx, errStopped
	}

	return ctx, nil
}

func (s *stopper) After(_ context.Context, st *ant.Statement, _ ant.Outcome) {
	if s.on && (st.SQL == "BEGIN" || st.SQL == "ROLLBACK") {
		s.ended = append(s.ended, st.SQL)
	}
}

// pgx prepares a statement again once it has dropped it, and may then find columns
// of another type, which come in a batch as nothing here can read. The write fails
// then, leaves nothing, and works when it is run again.
func TestAFirstStatementWhoseColumnsChangedIsRunAgain(t *testing.T) {
	onPgx(t, func(t *testing.T, target testdb.Target) {
		ctx := t.Context()

		db, sent := openCrates(
			t,
			target,
			func(c *pgx.ConnConfig) { c.StatementCacheCapacity = 1 },
		)

		for range 2 {
			_, err := db.Crates.InsertMany(ctx, crates(2))
			require.NoError(t, err)
		}

		_, err := db.DB().ExecContext(
			ctx,
			`CREATE SEQUENCE conf_crate_ids START 100;
			ALTER TABLE conf_crates ALTER COLUMN id DROP IDENTITY;
			ALTER TABLE conf_crates ALTER COLUMN id TYPE numeric,
				ALTER COLUMN id SET DEFAULT nextval('conf_crate_ids')`,
		)
		require.NoError(t, err)

		var one int
		require.NoError(t, db.DB().QueryRowContext(ctx, `SELECT $1::int`, 1).Scan(&one))

		_, err = db.Crates.InsertMany(ctx, crates(2))
		require.ErrorContains(t, err, "columns changed")

		for range 2 {
			rows := crates(2)
			_, err = db.Crates.InsertMany(ctx, rows)
			require.NoError(t, err)
			require.NotZero(t, rows[1].ID)
		}

		n, err := db.Crates.Count(ctx)
		require.NoError(t, err)
		require.EqualValues(t, 8, n)

		sent()

		_, err = db.Crates.InsertMany(ctx, crates(2))
		require.NoError(t, err)
		require.GreaterOrEqual(t, sent(), int64(3), "a numeric key keeps BEGIN apart")
	})
}

// Hoop is a row whose hook asks for the transaction it is written in.
type Hoop struct {
	ID   int64
	Name string
	tx   *sql.Tx
}

func (Hoop) Configure(b *ant.ModelBuilder[Hoop]) { b.Table("conf_hoops") }

func (h *Hoop) AfterInsert(ctx context.Context) error {
	db, ok := ctx.Value(hoopsKey{}).(*HoopDB)
	if !ok {
		return errors.New("no database in the context")
	}

	return db.Tx(ctx, func(tx *HoopDB) error {
		h.tx = ant.CurrentTx(tx)

		return nil
	})
}

type hoopsKey struct{}

type HoopDB struct {
	ant.Context
	Hoops ant.Table[Hoop]
}

// A hook can take the *sql.Tx of its write, which there is only if database/sql
// began the transaction.
func TestAHookGetsTheTxOfItsWrite(t *testing.T) {
	onPgx(t, func(t *testing.T, target testdb.Target) {
		db, err := ant.Open[HoopDB](t.Context(), target.Dialect, target.DSN)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		require.NoError(t, db.EnsureCreated(t.Context()))

		hoop := &Hoop{Name: "hoop"}
		require.NoError(t, db.Hoops.Insert(context.WithValue(t.Context(), hoopsKey{}, db), hoop))
		require.NotNil(t, hoop.tx)
	})
}
