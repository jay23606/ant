package lifecycle

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/skudra-go/ant"
	"github.com/skudra-go/ant/internal/testdb"
	"github.com/skudra-go/ant/tests/conformance/fixture"
)

// folder is a soft-deletable tree, for Recursive after WithDeleted.
type folder struct {
	ID        int64
	ParentID  *int64
	Name      string
	DeletedAt ant.DeletedAt
	Parent    *folder
	Children  []folder
}

func (folder) Configure(b *ant.ModelBuilder[folder]) { b.Table("conf_folders") }

var folders = ant.Fields[folder]()

type folderDB struct {
	ant.Context
	Folders ant.Table[folder]
}

// WithDeleted and OnlyDeleted change the filters of the query they are called on.
// Called after Union, From or Recursive, the rows they should reach are inside a
// derived source, so the call is refused rather than silently ignored (#861).
func TestConformanceFilterAfterSetIsRefused(t *testing.T) {
	testdb.ForEach(t, func(t *testing.T, target testdb.Target) {
		ctx := t.Context()
		now := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
		db := fixture.OpenEmps(t, target, &now)

		require.NoError(
			t,
			db.Emps.InsertOnly(ctx, &fixture.Emp{ID: 1, Name: "a"}, &fixture.Emp{ID: 2, Name: "b"}),
		)

		one := db.Emps.Where(ant.Eq(&fixture.Emps.ID, int64(1)))
		two := db.Emps.Where(ant.Eq(&fixture.Emps.ID, int64(2)))

		_, err := one.Union(two).WithDeleted().NoTracking().Count(ctx)
		require.ErrorContains(
			t,
			err,
			"must be set before From, FromCTE, Union, Intersect, Except, Recursive or RecursiveOne",
		)

		_, err = db.Emps.NoTracking().
			From(one.NoTracking()).
			OnlyDeleted().
			Count(ctx)
		require.ErrorContains(
			t,
			err,
			"must be set before From, FromCTE, Union, Intersect, Except, Recursive or RecursiveOne",
		)
	})
}

// Recursive sets its own derived source, so WithDeleted after it is refused too,
// rather than restoring nothing.
func TestConformanceRecursiveFilterAfterIsRefused(t *testing.T) {
	testdb.ForEach(t, func(t *testing.T, target testdb.Target) {
		ctx := t.Context()
		now := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)

		_, err := target.DB.ExecContext(ctx, fmt.Sprintf(
			`CREATE TABLE conf_folders (
			id BIGINT PRIMARY KEY,
			parent_id BIGINT NULL,
			name VARCHAR(20) NOT NULL,
			deleted_at %[1]s NULL)`,
			fixture.Timestamps[target.Name],
		))
		require.NoError(t, err)

		t.Cleanup(func() {
			_, _ = target.DB.ExecContext(context.Background(), "DROP TABLE conf_folders")
		})

		db, err := ant.Open[folderDB](
			ctx,
			target.Dialect,
			target.DSN,
			ant.WithNow(func() time.Time { return now }),
		)
		require.NoError(t, err)
		t.Cleanup(func() { db.Close() })

		_, err = db.Folders.InsertMany(ctx, []*folder{
			{ID: 1, Name: "root"},
			{ID: 2, ParentID: new(int64(1)), Name: "child"},
		})
		require.NoError(t, err)

		_, err = db.Folders.Where(ant.Eq(&folders.ID, int64(1))).
			Recursive(&folders.Children).
			WithDeleted().
			Restore(ctx)
		require.ErrorContains(
			t,
			err,
			"must be set before From, FromCTE, Union, Intersect, Except, Recursive or RecursiveOne",
		)

		_, err = db.Folders.Where(ant.Eq(&folders.ID, int64(1))).
			Recursive(&folders.Children).
			OnlyDeleted().
			Count(ctx)
		require.ErrorContains(
			t,
			err,
			"must be set before From, FromCTE, Union, Intersect, Except, Recursive or RecursiveOne",
		)

		_, err = db.Folders.Where(ant.Eq(&folders.ID, int64(1))).
			Union(db.Folders.Where(ant.Eq(&folders.ID, int64(2)))).
			Recursive(&folders.Children).
			WithDeleted().
			Count(ctx)
		require.ErrorContains(
			t,
			err,
			"must be set before From, FromCTE, Union, Intersect, Except, Recursive or RecursiveOne",
		)

		// The advised form keeps the deleted child: WithDeleted goes on the query
		// passed to From, and Recursive follows the tree from it.
		_, err = db.Folders.Where(ant.Eq(&folders.ID, int64(2))).Delete(ctx)
		require.NoError(t, err)

		n, err := db.Folders.WithDeleted().
			From(db.Folders.Where(ant.Eq(&folders.ID, int64(1)))).
			Recursive(&folders.Children).
			Count(ctx)
		require.NoError(t, err)
		require.EqualValues(t, 2, n)
	})
}

// The advised forms keep the rows: the filter goes on the query passed to From, on
// each side of Union, and Values may still lift the filters of the model it joins.
func TestConformanceAdvisedFilterFormReturnsDeleted(t *testing.T) {
	testdb.ForEach(t, func(t *testing.T, target testdb.Target) {
		ctx := t.Context()
		now := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
		db := fixture.OpenEmps(t, target, &now)

		require.NoError(
			t,
			db.Emps.InsertOnly(ctx, &fixture.Emp{ID: 1, Name: "a"}, &fixture.Emp{ID: 2, Name: "b"}),
		)

		_, err := db.Emps.Where(ant.Eq(&fixture.Emps.ID, int64(2))).Delete(ctx)
		require.NoError(t, err)

		deleted := db.Emps.Where(ant.Eq(&fixture.Emps.ID, int64(2))).OnlyDeleted().NoTracking()
		n, err := db.Emps.NoTracking().From(deleted).Count(ctx)
		require.NoError(t, err)
		require.EqualValues(t, 1, n)

		live := db.Emps.Where(ant.Eq(&fixture.Emps.ID, int64(1))).NoTracking()
		n, err = live.Union(deleted).Count(ctx)
		require.NoError(t, err)
		require.EqualValues(t, 2, n)

		// Values has no filters of its own, so IgnoreFilters still lifts the soft
		// delete of the model it joins: the deleted Emp 2 comes back.
		n, err = ant.Values(db, keyRow{ID: 2}).IgnoreFilters().
			JoinOn[fixture.Emp](ant.EqCol(&keyFields.ID, &fixture.Emps.ID)).
			Count(ctx)
		require.NoError(t, err)
		require.EqualValues(t, 1, n)
	})
}

// keyRow is a Values row with no timestamps, so the test reads the same on every
// target: the joined Emp supplies the timestamp columns.
type keyRow struct {
	ID int64
}

var keyFields = ant.Fields[keyRow]()
