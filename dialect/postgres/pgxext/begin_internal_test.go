package pgxext

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/skudra-go/ant/internal/pgfake"
)

func lateOn(t *testing.T) (*tx, *pgfake.Server) {
	t.Helper()

	server := &pgfake.Server{Answer: func(string) *pgfake.Result { return nil }}

	conn, err := server.Open(t).Conn(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	return &tx{conn: conn}, server
}

func TestLateTxThatRanNothingSendsNothing(t *testing.T) {
	for name, end := range map[string]func(*tx) error{
		"commit":   (*tx).Commit,
		"rollback": (*tx).Rollback,
	} {
		t.Run(name, func(t *testing.T) {
			late, _ := lateOn(t)

			require.NoError(t, end(late))
			require.False(t, late.begun)
			require.ErrorIs(t, late.Commit(), sql.ErrTxDone)
			require.ErrorIs(t, late.Rollback(), sql.ErrTxDone)
		})
	}
}

func TestLateTxRefusesStatementsOnceOver(t *testing.T) {
	late, _ := lateOn(t)
	require.NoError(t, late.Rollback())

	ended, cancel := context.WithCancel(t.Context())
	cancel()

	for ctx, want := range map[context.Context]error{
		t.Context(): sql.ErrTxDone,
		ended:       context.Canceled,
	} {
		_, err := late.ExecContext(ctx, "UPDATE t SET a = 1")
		require.ErrorIs(t, err, want)

		_, err = late.QueryContext(ctx, "SELECT 1")
		require.ErrorIs(t, err, want)
	}
}

func TestLateTxEndsWithItsConnection(t *testing.T) {
	late, _ := lateOn(t)
	late.begun = true

	require.NoError(t, late.conn.Close())
	require.ErrorIs(t, late.Rollback(), sql.ErrTxDone)
}
