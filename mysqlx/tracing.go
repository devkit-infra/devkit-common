package mysqlx

import (
	"context"
	"errors"
	"regexp"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

const tracerName = "github.com/devkit-infra/devkit-common/mysqlx"

// traceStatements makes every statement of db a client span of the request's
// trace, named "<operation> <table>" and carrying the statement without its
// values, the same rule as in the log (zlogger).
//
// It is what gorm.io/plugin/opentelemetry did until 2026-12-24, with its span
// names and attributes. That plugin imports the ClickHouse and PostgreSQL
// drivers, to read a server's address from their configurations too, so every
// service was linked with both, and their vulnerabilities were ours to follow.
func traceStatements(db *gorm.DB) error {
	addr := ""
	if d, ok := db.Dialector.(*mysql.Dialector); ok && d.DSNConfig != nil {
		addr = d.DSNConfig.Addr
	}
	type callback interface {
		Register(name string, fn func(*gorm.DB)) error
	}
	cb := db.Callback()
	for _, c := range []struct {
		before, after callback
		span          string
	}{
		{cb.Create().Before("gorm:create"), cb.Create().After("gorm:create"), "gorm.Create"},
		{cb.Query().Before("gorm:query"), cb.Query().After("gorm:query"), "gorm.Query"},
		{cb.Update().Before("gorm:update"), cb.Update().After("gorm:update"), "gorm.Update"},
		{cb.Delete().Before("gorm:delete"), cb.Delete().After("gorm:delete"), "gorm.Delete"},
		{cb.Row().Before("gorm:row"), cb.Row().After("gorm:row"), "gorm.Row"},
		{cb.Raw().Before("gorm:raw"), cb.Raw().After("gorm:raw"), "gorm.Raw"},
	} {
		if err := errors.Join(
			c.before.Register("mysqlx:start_span", startSpan(c.span, addr)),
			c.after.Register("mysqlx:end_span", endSpan),
		); err != nil {
			return err
		}
	}
	return nil
}

// spanContext is the context of a statement while it runs: the span's, and the
// one to put back when it is done. A handle is used for several statements in a
// row (Count, then Find), and the second is no child of the first.
type spanContext struct {
	context.Context
	parent context.Context
}

func startSpan(name, addr string) func(*gorm.DB) {
	return func(tx *gorm.DB) {
		parent := tx.Statement.Context
		ctx, _ := otel.Tracer(tracerName).Start(parent, name, trace.WithSpanKind(trace.SpanKindClient),
			trace.WithAttributes(semconv.DBSystemNameMySQL, semconv.ServerAddress(addr)))
		tx.Statement.Context = spanContext{ctx, parent}
	}
}

func endSpan(tx *gorm.DB) {
	ctx, ok := tx.Statement.Context.(spanContext)
	if !ok {
		return
	}
	tx.Statement.Context = ctx.parent
	span := trace.SpanFromContext(ctx)
	if !span.IsRecording() {
		return
	}
	defer span.End()

	// SQL still has its placeholders; the values are in Statement.Vars.
	statement := tx.Statement.SQL.String()
	operation := operationOf(statement)
	span.SetAttributes(semconv.DBQueryText(statement), semconv.DBOperationName(operation))
	if table := tx.Statement.Table; table != "" {
		summary := operation + " " + table
		span.SetName(summary)
		span.SetAttributes(semconv.DBCollectionName(table), semconv.DBQuerySummary(summary))
	}
	if tx.RowsAffected != -1 { // -1: rows the caller reads itself (Rows, Row)
		span.SetAttributes(attribute.Int64("db.rows_affected", tx.RowsAffected))
	}
	if err := tx.Error; err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		err = maskValues(err)
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
}

// operationRE finds the first word of a statement past the comments in front of
// it. A comment is matched to its end, or a word inside it would do.
var operationRE = regexp.MustCompile(`^(?:[\s;]|/\*(?:[^*]|\*+[^*/])*\*+/|(?:--|#)[^\n]*(?:\n|$))*(\w+)`)

// operationOf is what a statement does, in lower case: "select".
func operationOf(statement string) string {
	if m := operationRE.FindStringSubmatch(statement); m != nil {
		return strings.ToLower(m[1])
	}
	return ""
}
