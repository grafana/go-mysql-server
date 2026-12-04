//go:build !cgo && !gms_pure_go

package sqle_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	sqle "github.com/dolthub/go-mysql-server"
	"github.com/dolthub/go-mysql-server/memory"
	"github.com/dolthub/go-mysql-server/sql"
)

func TestAllowGoRegexWithoutCgo(t *testing.T) {
	db := memory.NewDatabase("db")
	pro := memory.NewDBProvider(db)
	e := sqle.NewDefault(pro)
	newCtx := func() *sql.Context {
		ctx := e.NewContext(t.Context(), sql.WithSession(memory.NewSession(sql.NewBaseSessionWithVariables(e.Variables()), pro)))
		ctx.SetCurrentDatabase("db")
		return ctx
	}
	query := func() ([]sql.Row, error) {
		ctx := newCtx()
		_, iter, _, err := e.Query(ctx, "SELECT REGEXP_LIKE('grafana', '^gra.*a$')")
		if err != nil {
			return nil, err
		}
		return sql.RowIterToRows(ctx, iter)
	}

	_, err := query()
	require.Error(t, err)
	require.Contains(t, err.Error(), "built without cgo")

	sqle.AllowGoRegexWithoutCgo()
	rows, err := query()
	require.NoError(t, err)
	require.Len(t, rows, 1)
}
