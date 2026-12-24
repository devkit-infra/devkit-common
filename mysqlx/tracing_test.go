package mysqlx

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"maps"
	"strings"
	"testing"

	gomysql "github.com/go-sql-driver/mysql"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

// server answers every statement alike: an insert or update touches two rows,
// a query returns the rows it is told to, or everything fails with err.
type server struct {
	rows int
	err  error
}

func (s server) Connect(context.Context) (driver.Conn, error) { return s, nil }
func (s server) Driver() driver.Driver                        { return nil }
func (s server) Prepare(string) (driver.Stmt, error)          { return nil, errors.New("not used") }
func (s server) Begin() (driver.Tx, error)                    { return nil, errors.New("not used") }
func (s server) Close() error                                 { return nil }
func (s server) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	return result{}, s.err
}
func (s server) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return &serverRows{left: s.rows}, s.err
}

type result struct{}

func (result) LastInsertId() (int64, error) { return 7, nil }
func (result) RowsAffected() (int64, error) { return 2, nil }

type serverRows struct{ left int }

func (*serverRows) Columns() []string { return []string{"id"} }
func (*serverRows) Close() error      { return nil }
func (r *serverRows) Next(dest []driver.Value) error {
	if r.left == 0 {
		return io.EOF
	}
	r.left--
	dest[0] = int64(7)
	return nil
}

// tracedDB is a handle on s with the spans Open installs.
func tracedDB(t *testing.T, s server) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(mysql.New(mysql.Config{
		DSN: "u:p@tcp(db.internal:3306)/x", Conn: sql.OpenDB(s), SkipInitializeWithVersion: true,
	}), &gorm.Config{Logger: newLogger(Config{}), DisableAutomaticPing: true, SkipDefaultTransaction: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := traceStatements(db); err != nil {
		t.Fatal(err)
	}
	return db
}

func recordSpans(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	was, spans := otel.GetTracerProvider(), tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
	t.Cleanup(func() { otel.SetTracerProvider(was) })
	return spans
}

// attributes of a span or of an event of it, as text.
func attributes(kv []attribute.KeyValue) map[string]string {
	out := map[string]string{}
	for _, a := range kv {
		out[string(a.Key)] = a.Value.Emit()
	}
	return out
}

// Every statement is a span of its own under the request's, named after what
// it does, and never carries a bound value. The names and the attributes are
// those of gorm.io/plugin/opentelemetry, which this replaced: the same test ran
// against both.
func TestStatementSpans(t *testing.T) {
	const table = "log_row"
	var rows []logRow
	var row logRow
	var n int64
	cases := map[string]struct {
		run   func(db *gorm.DB) error
		found int // rows a query returns
		err   error
		want  string // the name
		attrs map[string]string
	}{
		"create": {
			run:   func(db *gorm.DB) error { return db.Create(&logRow{Raw: marker}).Error },
			want:  "insert log_row",
			attrs: map[string]string{"db.query.text": "INSERT INTO `log_row` (`raw`) VALUES (?)", "db.rows_affected": "2"},
		},
		"find": {
			run:   func(db *gorm.DB) error { return db.Where("raw = ?", marker).Find(&rows).Error },
			found: 3, want: "select log_row",
			attrs: map[string]string{"db.query.text": "SELECT * FROM `log_row` WHERE raw = ?", "db.rows_affected": "3"},
		},
		"update": {
			run: func(db *gorm.DB) error {
				return db.Model(&logRow{}).Where("id = ?", 7).Updates(map[string]any{"raw": marker}).Error
			},
			want:  "update log_row",
			attrs: map[string]string{"db.query.text": "UPDATE `log_row` SET `raw`=? WHERE id = ?", "db.rows_affected": "2"},
		},
		"delete": {
			run:   func(db *gorm.DB) error { return db.Where("raw = ?", marker).Delete(&logRow{}).Error },
			want:  "delete log_row",
			attrs: map[string]string{"db.query.text": "DELETE FROM `log_row` WHERE raw = ?", "db.rows_affected": "2"},
		},
		"count": {
			run:   func(db *gorm.DB) error { return db.Model(&logRow{}).Where("raw = ?", marker).Count(&n).Error },
			found: 1, want: "select log_row",
			attrs: map[string]string{"db.query.text": "SELECT count(*) FROM `log_row` WHERE raw = ?", "db.rows_affected": "1"},
		},
		// no table and no number of rows: GORM knows neither
		"raw scan": {
			run:   func(db *gorm.DB) error { return db.Raw("SELECT id FROM log_row WHERE raw = ?", marker).Scan(&n).Error },
			found: 1, want: "gorm.Row",
			attrs: map[string]string{"db.query.text": "SELECT id FROM log_row WHERE raw = ?"},
		},
		"exec": {
			run: func(db *gorm.DB) error {
				return db.Exec("/* job */ -- nightly\n UPDATE log_row SET raw = ?", marker).Error
			},
			want:  "gorm.Raw",
			attrs: map[string]string{"db.query.text": "/* job */ -- nightly\n UPDATE log_row SET raw = ?", "db.operation.name": "update", "db.rows_affected": "2"},
		},
		// a row that is not there is an answer
		"not found": {
			run:   func(db *gorm.DB) error { return db.Where("raw = ?", marker).First(&row).Error },
			err:   gorm.ErrRecordNotFound,
			want:  "select log_row",
			attrs: map[string]string{"db.query.text": "SELECT * FROM `log_row` WHERE raw = ? ORDER BY `log_row`.`id` LIMIT ?", "db.rows_affected": "0"},
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			spans := recordSpans(t)
			ctx, request := otel.Tracer("test").Start(context.Background(), "request")
			db := tracedDB(t, server{rows: c.found}).WithContext(ctx)
			if err := c.run(db); !errors.Is(err, c.err) {
				t.Fatal(err)
			}
			ended := spans.Ended()
			if len(ended) != 1 {
				t.Fatalf("%d spans, want 1", len(ended))
			}
			s := ended[0]
			want := map[string]string{"db.system.name": "mysql", "server.address": "db.internal:3306"}
			if op, on, ok := strings.Cut(c.want, " "); ok {
				want["db.operation.name"], want["db.collection.name"], want["db.query.summary"] = op, on, c.want
			} else {
				want["db.operation.name"] = "select"
			}
			maps.Copy(want, c.attrs)
			if got := attributes(s.Attributes()); s.Name() != c.want || !maps.Equal(got, want) {
				t.Errorf("span %q\n got %v\nwant %q %v", s.Name(), got, c.want, want)
			}
			if s.SpanKind() != trace.SpanKindClient || s.Parent().SpanID() != request.SpanContext().SpanID() {
				t.Errorf("kind %s, parent %s: want a client span of the request", s.SpanKind(), s.Parent().SpanID())
			}
			if s.Status().Code != codes.Unset || len(s.Events()) != 0 {
				t.Errorf("status %v, events %v: nothing failed", s.Status(), s.Events())
			}
		})
	}
}

func TestOperationOf(t *testing.T) {
	for statement, want := range map[string]string{
		"SELECT 1":                                   "select",
		" ;\n\tInsert INTO t VALUES (?)":             "insert",
		"/* a * b **/ -- c\n# d\nDELETE FROM t -- e": "delete",
		"WITH x AS (SELECT 1) SELECT * FROM x":       "with",
		"-- nothing":                                 "",
		"/* never closed UPDATE t":                   "",
		"":                                           "",
	} {
		if got := operationOf(statement); got != want {
			t.Errorf("%q: %q, want %q", statement, got, want)
		}
	}
}

// A failed statement is an error of its span, in the words of the log: without
// the value MySQL quotes in its message.
func TestStatementSpanOfAFailure(t *testing.T) {
	for name, c := range map[string]struct {
		err             error
		message, ofType string
	}{
		"duplicate": {
			&gomysql.MySQLError{Number: 1062, Message: "Duplicate entry '" + marker + "' for key 'log_row.uk_raw'"},
			"Error 1062: Duplicate entry '?' for key 'log_row.uk_raw'", "*mysql.MySQLError",
		},
		"not MySQL's": {errors.New("invalid connection"), "invalid connection", "*errors.errorString"},
	} {
		t.Run(name, func(t *testing.T) {
			spans := recordSpans(t)
			if err := tracedDB(t, server{err: c.err}).Create(&logRow{Raw: marker}).Error; !errors.Is(err, c.err) {
				t.Fatalf("the caller must get the driver's error: %v", err)
			}
			s := spans.Ended()[0]
			if s.Name() != "insert log_row" || s.Status().Code != codes.Error || s.Status().Description != c.message {
				t.Errorf("%q, status %+v", s.Name(), s.Status())
			}
			if len(s.Events()) != 1 || s.Events()[0].Name != "exception" {
				t.Fatalf("events: %+v", s.Events())
			}
			if got := attributes(s.Events()[0].Attributes); got["exception.message"] != c.message || got["exception.type"] != c.ofType {
				t.Errorf("event: %v", got)
			}
		})
	}
}

// Two statements on one handle are neighbours: the first gives the context back.
func TestStatementSpansOnOneHandle(t *testing.T) {
	spans := recordSpans(t)
	ctx, request := otel.Tracer("test").Start(context.Background(), "request")
	q := tracedDB(t, server{rows: 1}).WithContext(ctx).Model(&logRow{}).Where("raw = ?", marker)
	var n int64
	var rows []logRow
	if err := q.Count(&n).Error; err != nil {
		t.Fatal(err)
	}
	if err := q.Find(&rows).Error; err != nil {
		t.Fatal(err)
	}
	if len(spans.Ended()) != 2 {
		t.Fatalf("%d spans, want 2", len(spans.Ended()))
	}
	for _, s := range spans.Ended() {
		if s.Parent().SpanID() != request.SpanContext().SpanID() {
			t.Errorf("%s: %v is not a child of the request", s.Name(), attributes(s.Attributes())["db.query.text"])
		}
	}
}
