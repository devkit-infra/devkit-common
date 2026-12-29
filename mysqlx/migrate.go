package mysqlx

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/user"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	gomysql "github.com/go-sql-driver/mysql"

	"github.com/devkit-infra/devkit-common/zlog"
)

var (
	// ErrMigrationDirty means a migration started and did not finish; nothing
	// more runs until an operator resolves it.
	ErrMigrationDirty = errors.New("mysqlx: schema_migrations is dirty")
	// ErrBaselineRequired means another tool recorded migrations in this database.
	ErrBaselineRequired = errors.New("mysqlx: existing external migration records require an explicit baseline")
)

// MigrationResolution is what an operator did with a dirty migration.
type MigrationResolution string

const (
	// ResolveApplied records the dirty migration as applied, after the operator
	// completed or verified it by hand.
	ResolveApplied MigrationResolution = "applied"
	// ResolveRetry records the dirty migration as not applied, after the
	// operator undid its partial changes; the next run executes it again.
	ResolveRetry MigrationResolution = "retry"
)

// MigrationOptions controls one explicit migration command. Baseline and
// Resolve only change the migration records; they execute no migration file.
type MigrationOptions struct {
	// Service names whose migrations these are. The history is kept per
	// service: services that share a database (mysql.source platform) each
	// have their own directory, versions, dirty state and lock. Required.
	Service string
	// Dir holds <version>_<description>.up.sql, the files testx.WithMySQL reads.
	Dir string
	// Executor is written to the audit table. Default: the OS user and host.
	Executor string
	// LockTimeout is how long to wait for another migration of the same
	// service in the same database. Default 60s.
	LockTimeout time.Duration
	// Baseline, when set, marks every migration up to this version as applied
	// without running it. 0 records an empty baseline.
	Baseline *int64
	// Resolve clears a dirty state; ResolveVersion must be the dirty version.
	Resolve        MigrationResolution
	ResolveVersion int64
	// VerifyAccount requires the connection to use target.DB and target.User,
	// as a service's own database does (mysql.source service).
	VerifyAccount bool
	// OnApplied, when set, is called after each migration that succeeded.
	OnApplied func(AppliedMigration)
}

// AppliedMigration is one migration file that ran successfully.
type AppliedMigration struct {
	Version  int64
	File     string
	Checksum string
	Duration time.Duration
}

// MigrationResult is the state after a migration command.
type MigrationResult struct {
	Version int64
	Applied []AppliedMigration
}

// Migration is one *.up.sql file.
type Migration struct {
	Version  int64
	File     string
	Checksum string // SHA-256 of the file's bytes, hex
	sql      string
}

var migrationName = regexp.MustCompile(`^([0-9]+)(?:_.+)?\.up\.sql$`)

// ParseMigrationVersion reads a non-negative numeric migration version.
func ParseMigrationVersion(s string) (int64, error) {
	if s == "" {
		return 0, errors.New("mysqlx: empty migration version")
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, fmt.Errorf("mysqlx: migration version %q is not a non-negative integer", s)
		}
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("mysqlx: migration version %q: %w", s, err)
	}
	return v, nil
}

// LoadMigrations reads dir's *.up.sql files and sorts them by numeric version.
// Down migrations and other files are ignored. A directory without up
// migrations, a file without executable SQL, and a file using the mysql
// client's DELIMITER directive are errors. MySQL executable comments
// (/*! ... */) are preserved.
func LoadMigrations(dir string) ([]Migration, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("mysqlx: read migrations: %w", err)
	}
	var out []Migration
	seen := map[int64]string{}
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".up.sql") {
			continue
		}
		m := migrationName.FindStringSubmatch(name)
		if m == nil {
			return nil, fmt.Errorf("mysqlx: %s: name a migration <version>_<description>.up.sql, e.g. 000001_init.up.sql", name)
		}
		v, err := ParseMigrationVersion(m[1])
		if err != nil {
			return nil, fmt.Errorf("mysqlx: %s: %w", name, err)
		}
		if v == 0 {
			return nil, fmt.Errorf("mysqlx: %s: migration versions start at 1", name)
		}
		if prev, ok := seen[v]; ok {
			return nil, fmt.Errorf("mysqlx: %s and %s have the same migration version %d", prev, name, v)
		}
		seen[v] = name
		path := filepath.Join(dir, name)
		info, err := os.Stat(path)
		if err != nil {
			return nil, fmt.Errorf("mysqlx: %w", err)
		}
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("mysqlx: %s is not a regular file", path)
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("mysqlx: %w", err)
		}
		body := bytes.TrimPrefix(b, []byte{0xef, 0xbb, 0xbf})
		if len(bytes.TrimSpace(body)) == 0 {
			return nil, fmt.Errorf("mysqlx: %s is empty", path)
		}
		if err := validateMigrationSQL(string(body)); err != nil {
			return nil, fmt.Errorf("mysqlx: %s: %w", path, err)
		}
		sum := sha256.Sum256(b)
		out = append(out, Migration{Version: v, File: name, Checksum: hex.EncodeToString(sum[:]), sql: string(body)})
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("mysqlx: no *.up.sql in %s", dir)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Version < out[j].Version })
	return out, nil
}

// Migrate applies the pending migrations of opts.Dir to target on one
// dedicated connection, which holds a MySQL GET_LOCK for the whole command.
// MySQL commits DDL implicitly: a failed migration stays dirty and is never
// retried automatically.
func Migrate(ctx context.Context, target Target, opts MigrationOptions) (MigrationResult, error) {
	var res MigrationResult
	if inTakeover() {
		return res, errors.New("mysqlx: migrations are refused in takeover mode") // [takeover]
	}
	if opts.Service == "" || len(opts.Service) > maxMigrationService {
		return res, fmt.Errorf("mysqlx: migrations need the name of the service they belong to (1 to %d bytes), got %q", maxMigrationService, opts.Service)
	}
	if opts.Baseline != nil && opts.Resolve != "" {
		return res, errors.New("mysqlx: baseline and resolve cannot be combined")
	}
	if opts.Resolve != "" && opts.Resolve != ResolveApplied && opts.Resolve != ResolveRetry {
		return res, fmt.Errorf("mysqlx: unknown migration resolution %q (applied or retry)", opts.Resolve)
	}
	if opts.Baseline != nil && *opts.Baseline < 0 {
		return res, errors.New("mysqlx: baseline must not be negative")
	}
	if opts.LockTimeout < 0 {
		return res, errors.New("mysqlx: migration lock timeout must not be negative")
	}
	if opts.LockTimeout == 0 {
		opts.LockTimeout = 60 * time.Second
	}
	if opts.Executor == "" {
		opts.Executor = defaultMigrationExecutor()
	}
	if len(opts.Executor) > 255 {
		return res, errors.New("mysqlx: migration executor is longer than 255 bytes")
	}
	files, err := LoadMigrations(opts.Dir)
	if err != nil {
		return res, err
	}
	if target.Addr == "" || target.DB == "" || target.User == "" {
		return res, fmt.Errorf("mysqlx: target is incomplete: addr=%q db=%q user=%q", target.Addr, target.DB, target.User)
	}
	dc, err := gomysql.ParseDSN(target.DSN())
	if err != nil {
		return res, errors.New("mysqlx: invalid migration DSN; check mysql.params")
	}
	dc.MultiStatements = true
	// DDL on a large table takes longer than the 30s a service's queries get.
	// An explicit mysql.params readTimeout is kept; the context still cancels.
	params, _ := url.ParseQuery(strings.TrimPrefix(strings.TrimSpace(target.Params), "&"))
	if _, ok := params["readTimeout"]; !ok {
		dc.ReadTimeout = 0
	}
	connector, err := gomysql.NewConnector(dc)
	if err != nil {
		return res, fmt.Errorf("mysqlx: migration connection: %w", err)
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	defer db.Close()

	connectCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	conn, err := db.Conn(connectCtx)
	cancel()
	if err != nil {
		return res, fmt.Errorf("mysqlx: connect to %s/%s as %s: %w%s", target.Addr, target.DB, target.User, err, hint)
	}
	s := &migrationSession{conn: conn, opts: opts, files: files}
	defer func() {
		// The connection is never reused: closing it releases the lock and
		// whatever session state a migration file left behind.
		clean, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if s.locked {
			_, _ = conn.ExecContext(clean, "DO RELEASE_LOCK(?)", s.lock)
		}
		cancel()
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		_ = conn.Close()
	}()

	var dbName sql.NullString
	if err := conn.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&dbName); err != nil {
		return res, fmt.Errorf("mysqlx: migration database: %w", err)
	}
	if !dbName.Valid || dbName.String == "" {
		return res, errors.New("mysqlx: migration connection has no database")
	}
	if opts.VerifyAccount {
		var account string
		if err := conn.QueryRowContext(ctx, "SELECT CURRENT_USER()").Scan(&account); err != nil {
			return res, fmt.Errorf("mysqlx: migration account: %w", err)
		}
		if dbName.String != target.DB || !strings.HasPrefix(account, target.User+"@") {
			return res, fmt.Errorf("mysqlx: connected to database %q as %s, want the service's own %q as %s", dbName.String, account, target.DB, target.User)
		}
	}
	s.database = dbName.String
	// One migration of a service at a time; the services of a database do
	// not wait for each other. A database name cannot hold a slash.
	s.lock = migrationLock(s.database + "/" + opts.Service)
	// What they share are the two record tables: creating them is the one
	// step taken under a lock of the database.
	s.schemaLock = migrationLock(s.database)
	s.versions = quoteMigrationIdent(s.database) + ".`schema_migrations`"
	s.audit = quoteMigrationIdent(s.database) + ".`schema_migrations_audit`"

	if _, err := conn.ExecContext(ctx, "SET SESSION autocommit = 1"); err != nil {
		return res, fmt.Errorf("mysqlx: migration session: %w", err)
	}
	if err := s.acquire(ctx); err != nil {
		return res, err
	}
	return s.run(ctx)
}

func defaultMigrationExecutor() string {
	name := "unknown"
	if u, err := user.Current(); err == nil && u.Username != "" {
		name = u.Username
	}
	host, _ := os.Hostname()
	if host == "" {
		return name
	}
	return name + "@" + host
}

func quoteMigrationIdent(s string) string {
	return "`" + strings.ReplaceAll(s, "`", "``") + "`"
}

// maxMigrationService is the width of the service column of the record tables.
const maxMigrationService = 128

// migrationLock is the name of a MySQL user lock (at most 64 characters).
func migrationLock(of string) string {
	sum := sha256.Sum256([]byte(of))
	return "devkit-migrate-" + hex.EncodeToString(sum[:])[:40]
}

type migrationSession struct {
	conn            *sql.Conn
	opts            MigrationOptions
	files           []Migration
	database        string
	lock            string
	schemaLock      string
	versions, audit string
	locked          bool
}

func (s *migrationSession) acquire(ctx context.Context) error {
	deadline := time.Now().Add(s.opts.LockTimeout)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		remaining := time.Until(deadline)
		wait := 1
		if remaining <= 0 {
			wait = 0
		}
		var got sql.NullInt64
		if err := s.conn.QueryRowContext(ctx, "SELECT GET_LOCK(?, ?)", s.lock, wait).Scan(&got); err != nil {
			return fmt.Errorf("mysqlx: acquire migration lock: %w", err)
		}
		if !got.Valid {
			return errors.New("mysqlx: acquire migration lock: MySQL returned NULL")
		}
		if got.Int64 == 1 {
			s.locked = true
			return nil
		}
		if !time.Now().Before(deadline) {
			return fmt.Errorf("mysqlx: another migration of service %s holds the lock of database %s (waited %s)", s.opts.Service, s.database, s.opts.LockTimeout)
		}
	}
}

// check makes sure this session still owns the lock and is on the same database.
func (s *migrationSession) check(ctx context.Context) error {
	var owned sql.NullBool
	var db sql.NullString
	var auto int
	if err := s.conn.QueryRowContext(ctx, "SELECT IS_USED_LOCK(?) = CONNECTION_ID(), DATABASE(), @@SESSION.autocommit", s.lock).Scan(&owned, &db, &auto); err != nil {
		return fmt.Errorf("mysqlx: check migration lock: %w", err)
	}
	if !owned.Valid || !owned.Bool {
		return errors.New("mysqlx: migration lock was lost")
	}
	if !db.Valid || db.String != s.database {
		return fmt.Errorf("mysqlx: migration changed the database from %q to %q", s.database, db.String)
	}
	if auto != 1 {
		return errors.New("mysqlx: migration left autocommit disabled")
	}
	return nil
}

type migrationAudit struct {
	id       int64
	version  int64
	checksum string
	action   string
	status   string
}

type migrationState struct {
	hasVersions, hasAudit bool
	// others: other services have migration records in this database.
	others         bool
	current        int64
	dirty          bool
	rows           int
	managed        bool
	hasApplied     bool
	external       []string
	existingTables []string
	applied        map[int64]migrationAudit
	last           *migrationAudit
}

var externalMigrationTables = []string{"flyway_schema_history", "goose_db_version", "DATABASECHANGELOG"}

func (s *migrationSession) state(ctx context.Context) (*migrationState, error) {
	st := &migrationState{applied: map[int64]migrationAudit{}}
	rows, err := s.conn.QueryContext(ctx, "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_TYPE = 'BASE TABLE'", s.database)
	if err != nil {
		return nil, fmt.Errorf("mysqlx: read migration tables: %w", err)
	}
	tables := map[string]string{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			_ = rows.Close()
			return nil, err
		}
		tables[strings.ToLower(name)] = name
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	_ = rows.Close()
	_, st.hasVersions = tables["schema_migrations"]
	_, st.hasAudit = tables["schema_migrations_audit"]
	externalSet := map[string]bool{
		"schema_migrations":       true,
		"schema_migrations_audit": true,
	}
	for _, name := range externalMigrationTables {
		externalSet[strings.ToLower(name)] = true
	}
	for lower, actual := range tables {
		if !externalSet[lower] {
			st.existingTables = append(st.existingTables, actual)
		}
	}
	sort.Strings(st.existingTables)

	byService, err := s.serviceColumns(ctx)
	if err != nil {
		return nil, err
	}
	if st.hasAudit && !byService["schema_migrations_audit"] {
		return nil, errors.New("mysqlx: schema_migrations_audit has no service column: it is not this migration executor's table; move it away, then baseline")
	}

	// A record of this service, or one that names no service: the table of
	// another tool (golang-migrate keeps version and dirty in a table of this
	// name, without a service column), which a baseline adopts.
	type record struct {
		rows    int
		current int64
		dirty   bool
	}
	var own, foreign record
	if st.hasVersions {
		q, args := "SELECT '', version, dirty FROM "+s.versions, []any(nil)
		if byService["schema_migrations"] {
			q, args = "SELECT service, version, dirty FROM "+s.versions+" WHERE service IN (?, '')", []any{s.opts.Service}
		}
		rows, err := s.conn.QueryContext(ctx, q, args...)
		if err != nil {
			return nil, fmt.Errorf("mysqlx: read schema_migrations (version, dirty): %w", err)
		}
		for rows.Next() {
			var service string
			var v sql.NullInt64
			var d sql.NullInt64
			if err := rows.Scan(&service, &v, &d); err != nil {
				_ = rows.Close()
				return nil, fmt.Errorf("mysqlx: read schema_migrations (version, dirty): %w", err)
			}
			if !v.Valid || !d.Valid {
				_ = rows.Close()
				return nil, errors.New("mysqlx: schema_migrations has a NULL version or dirty value")
			}
			r := &foreign
			if service != "" {
				r = &own
			}
			r.rows++
			if v.Int64 > r.current {
				r.current = v.Int64
			}
			if d.Int64 != 0 {
				r.dirty = true
			}
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}
	if st.hasAudit {
		if err := s.conn.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM "+s.audit+" WHERE service <> ?)", s.opts.Service).Scan(&st.others); err != nil {
			return nil, fmt.Errorf("mysqlx: read schema_migrations_audit: %w", err)
		}
		rows, err := s.conn.QueryContext(ctx, "SELECT id, version, checksum, action, status FROM "+s.audit+" WHERE service = ? ORDER BY id", s.opts.Service)
		if err != nil {
			return nil, fmt.Errorf("mysqlx: read schema_migrations_audit: %w", err)
		}
		for rows.Next() {
			var a migrationAudit
			if err := rows.Scan(&a.id, &a.version, &a.checksum, &a.action, &a.status); err != nil {
				_ = rows.Close()
				return nil, err
			}
			st.managed = true
			switch a.status {
			case "applied":
				st.hasApplied = true
				if a.version > 0 {
					st.applied[a.version] = a
				}
			case "reverted":
				delete(st.applied, a.version)
			case "running", "failed":
			default:
				_ = rows.Close()
				return nil, fmt.Errorf("mysqlx: schema_migrations_audit has unknown status %q", a.status)
			}
			last := a
			st.last = &last
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}
	st.rows, st.current, st.dirty = own.rows, own.current, own.dirty
	if !st.managed && own.rows == 0 {
		st.rows, st.current, st.dirty = foreign.rows, foreign.current, foreign.dirty
	}
	if !st.managed {
		if st.rows > 0 {
			st.external = append(st.external, fmt.Sprintf("schema_migrations (version %d)", st.current))
		}
		for _, name := range externalMigrationTables {
			actual, ok := tables[strings.ToLower(name)]
			if !ok {
				continue
			}
			var n int
			q := "SELECT EXISTS(SELECT 1 FROM " + quoteMigrationIdent(s.database) + "." + quoteMigrationIdent(actual) + ")"
			if err := s.conn.QueryRowContext(ctx, q).Scan(&n); err != nil {
				return nil, fmt.Errorf("mysqlx: read %s: %w", actual, err)
			}
			if n != 0 {
				st.external = append(st.external, actual)
			}
		}
	}
	return st, nil
}

// serviceColumns reports which of the two record tables have the service
// column, keyed by the table's name in lower case.
func (s *migrationSession) serviceColumns(ctx context.Context) (map[string]bool, error) {
	rows, err := s.conn.QueryContext(ctx, "SELECT TABLE_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME IN ('schema_migrations', 'schema_migrations_audit') AND COLUMN_NAME = 'service'", s.database)
	if err != nil {
		return nil, fmt.Errorf("mysqlx: read migration tables: %w", err)
	}
	defer rows.Close()
	out := map[string]bool{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		out[strings.ToLower(name)] = true
	}
	return out, rows.Err()
}

func latestApplied(applied map[int64]migrationAudit) int64 {
	var v int64
	for k := range applied {
		if k > v {
			v = k
		}
	}
	return v
}

// verifyFiles compares the files with what was applied and returns the pending ones.
func (s *migrationSession) verifyFiles(st *migrationState, dirtyVersion int64) ([]Migration, error) {
	byVersion := map[int64]Migration{}
	for _, f := range s.files {
		byVersion[f.Version] = f
	}
	var applied []int64
	for v := range st.applied {
		applied = append(applied, v)
	}
	sort.Slice(applied, func(i, j int) bool { return applied[i] < applied[j] })
	for _, v := range applied {
		f, ok := byVersion[v]
		if !ok {
			return nil, fmt.Errorf("mysqlx: applied migration %d is missing from %s", v, s.opts.Dir)
		}
		if f.Checksum != st.applied[v].checksum {
			return nil, fmt.Errorf("mysqlx: applied migration %s has changed (checksum %s, recorded %s); restore it and add a new migration", f.File, f.Checksum, st.applied[v].checksum)
		}
	}
	current := latestApplied(st.applied)
	var pending []Migration
	for _, f := range s.files {
		if _, ok := st.applied[f.Version]; ok {
			continue
		}
		if f.Version <= current && f.Version != dirtyVersion {
			return nil, fmt.Errorf("mysqlx: migration %s is older than the current version %d and was never applied", f.File, current)
		}
		pending = append(pending, f)
	}
	return pending, nil
}

func (s *migrationSession) run(ctx context.Context) (MigrationResult, error) {
	st, err := s.state(ctx)
	if err != nil {
		return MigrationResult{}, err
	}
	res := MigrationResult{Version: st.current}
	o := s.opts

	if o.Baseline != nil {
		return s.baseline(ctx, st)
	}
	if o.Resolve != "" {
		return s.resolve(ctx, st)
	}
	if st.dirty {
		if !st.managed {
			return res, fmt.Errorf("%w at version %d (recorded by another tool); repair it with that tool before baselining", ErrMigrationDirty, st.current)
		}
		return res, dirtyError(st.current, nil)
	}
	if len(st.external) > 0 {
		return res, fmt.Errorf("%w: %s; confirm which migrations are already applied and run --migrate-baseline=<version>", ErrBaselineRequired, strings.Join(st.external, ", "))
	}
	if !st.managed && len(st.existingTables) > 0 {
		whose := "no migration records"
		if st.others {
			whose = "migration records of other services only"
		}
		return res, fmt.Errorf("%w: database %s already contains tables (%s) and %s; confirm which migrations of service %s are already applied and run --migrate-baseline=<version> (0 when none of them is)",
			ErrBaselineRequired, s.database, summarizeMigrationTables(st.existingTables), whose, s.opts.Service)
	}
	if st.managed {
		if want := latestApplied(st.applied); !st.hasVersions || st.current != want || st.rows > 1 {
			return res, fmt.Errorf("mysqlx: schema_migrations (version %d) disagrees with schema_migrations_audit (version %d); another tool may have changed it", st.current, want)
		}
	}
	pending, err := s.verifyFiles(st, 0)
	if err != nil {
		return res, err
	}
	if err := s.createTables(ctx); err != nil {
		return res, err
	}
	for _, f := range pending {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		if inTakeover() {
			return res, errors.New("mysqlx: migrations are refused in takeover mode") // [takeover]
		}
		if err := s.check(ctx); err != nil {
			return res, err
		}
		start := time.Now()
		var auditID int64
		err := s.tx(ctx, func(tx *sql.Tx) error {
			if err := s.setVersion(ctx, tx, f.Version, true); err != nil {
				return err
			}
			r, err := tx.ExecContext(ctx, "INSERT INTO "+s.audit+" (service, version, filename, checksum, duration_ms, executor, action, status, started_at) VALUES (?, ?, ?, ?, 0, ?, 'apply', 'running', UTC_TIMESTAMP(3))",
				o.Service, f.Version, f.File, f.Checksum, o.Executor)
			if err != nil {
				return err
			}
			auditID, err = r.LastInsertId()
			return err
		})
		if err != nil {
			return res, fmt.Errorf("mysqlx: record start of migration %s: %w", f.File, err)
		}

		_, execErr := s.conn.ExecContext(ctx, f.sql)
		if execErr == nil {
			execErr = s.check(ctx)
		}
		took := time.Since(start)
		if execErr != nil {
			s.recordFailure(f, auditID, took, execErr)
			return res, dirtyError(f.Version, fmt.Errorf("migration %s failed: %w", f.File, maskedMigrationError(execErr)))
		}
		err = s.tx(ctx, func(tx *sql.Tx) error {
			if err := s.setVersion(ctx, tx, f.Version, false); err != nil {
				return err
			}
			_, err := tx.ExecContext(ctx, "UPDATE "+s.audit+" SET status = 'applied', duration_ms = ?, finished_at = UTC_TIMESTAMP(3) WHERE id = ?", took.Milliseconds(), auditID)
			return err
		})
		if err != nil {
			return res, dirtyError(f.Version, fmt.Errorf("record completion of migration %s: %w", f.File, err))
		}
		a := AppliedMigration{Version: f.Version, File: f.File, Checksum: f.Checksum, Duration: took}
		res.Version = f.Version
		res.Applied = append(res.Applied, a)
		if o.OnApplied != nil {
			o.OnApplied(a)
		}
	}
	return res, nil
}

func dirtyError(version int64, cause error) error {
	help := fmt.Sprintf("version %d; inspect the database, then run --migrate-resolve=%d:applied (completed by hand) or --migrate-resolve=%d:retry (partial changes undone)", version, version, version)
	if cause != nil {
		return fmt.Errorf("%w: %s: %w", ErrMigrationDirty, help, cause)
	}
	return fmt.Errorf("%w: %s", ErrMigrationDirty, help)
}

type migrationMaskedError struct{ err error }

func (e migrationMaskedError) Error() string { return MaskValues(e.err.Error()) }
func (e migrationMaskedError) Unwrap() error { return e.err }

func maskedMigrationError(err error) error {
	if err == nil {
		return nil
	}
	return migrationMaskedError{err}
}

func (s *migrationSession) recordFailure(f Migration, id int64, took time.Duration, cause error) {
	// Best effort, on the same connection only. The dirty flag was written
	// before the migration started and stays set either way.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	warn := func(err error) {
		zlog.Warn("could not record migration failure in audit table",
			zlog.Int("migration_version", f.Version), zlog.Str("file", f.File),
			zlog.Err(maskedMigrationError(err)))
	}
	if err := s.check(ctx); err != nil {
		warn(err)
		return
	}
	msg := MaskValues(cause.Error())
	if len(msg) > 2000 {
		msg = strings.ToValidUTF8(msg[:2000], "")
	}
	res, err := s.conn.ExecContext(ctx, "UPDATE "+s.audit+" SET status = 'failed', duration_ms = ?, error = ?, finished_at = UTC_TIMESTAMP(3) WHERE id = ? AND version = ?",
		took.Milliseconds(), msg, id, f.Version)
	if err == nil {
		var n int64
		n, err = res.RowsAffected()
		if err == nil && n == 0 {
			err = errors.New("audit record was not updated")
		}
	}
	if err != nil {
		warn(err)
	}
}

// serviceColumn is how both record tables name the service: compared byte by
// byte, so that two names never share a history.
const serviceColumn = "service VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL"

// createTables makes the two record tables, which the services of a database
// share, and gives another tool's schema_migrations (version, dirty) the
// service column. It is the only step under the lock of the database: two
// services that migrate a database for the first time at the same moment
// would otherwise both create or alter the tables.
func (s *migrationSession) createTables(ctx context.Context) error {
	if err := s.check(ctx); err != nil {
		return err
	}
	var got sql.NullInt64
	if err := s.conn.QueryRowContext(ctx, "SELECT GET_LOCK(?, 30)", s.schemaLock).Scan(&got); err != nil {
		return fmt.Errorf("mysqlx: lock the migration tables: %w", err)
	}
	if !got.Valid || got.Int64 != 1 {
		return fmt.Errorf("mysqlx: another migration is creating the migration tables of database %s (waited 30s)", s.database)
	}
	defer func() {
		clean, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = s.conn.ExecContext(clean, "DO RELEASE_LOCK(?)", s.schemaLock)
	}()

	if _, err := s.conn.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS "+s.versions+" ("+serviceColumn+" PRIMARY KEY, version BIGINT NOT NULL, dirty BOOLEAN NOT NULL) ENGINE=InnoDB"); err != nil {
		return fmt.Errorf("mysqlx: create schema_migrations: %w", err)
	}
	if _, err := s.conn.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS "+s.audit+` (
  id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
  `+serviceColumn+`,
  version BIGINT NOT NULL,
  filename VARCHAR(255) NOT NULL,
  checksum CHAR(64) NOT NULL,
  duration_ms BIGINT NOT NULL DEFAULT 0,
  executor VARCHAR(255) NOT NULL,
  action VARCHAR(32) NOT NULL,
  status VARCHAR(16) NOT NULL,
  error TEXT NULL,
  started_at DATETIME(3) NOT NULL,
  finished_at DATETIME(3) NULL,
  KEY idx_schema_migrations_audit_service (service, version)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`); err != nil {
		return fmt.Errorf("mysqlx: create schema_migrations_audit: %w", err)
	}
	byService, err := s.serviceColumns(ctx)
	if err != nil {
		return err
	}
	if !byService["schema_migrations"] {
		// Another tool's table: its record, if it has one, gets the empty
		// service name, which the baseline that adopts it removes.
		if _, err := s.conn.ExecContext(ctx, "ALTER TABLE "+s.versions+" ADD COLUMN "+serviceColumn+" FIRST, DROP PRIMARY KEY, ADD PRIMARY KEY (service)"); err != nil {
			return fmt.Errorf("mysqlx: add the service column to schema_migrations: %w", err)
		}
	}
	return s.check(ctx)
}

func (s *migrationSession) tx(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := s.conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func (s *migrationSession) setVersion(ctx context.Context, tx *sql.Tx, version int64, dirty bool) error {
	if _, err := tx.ExecContext(ctx, "DELETE FROM "+s.versions+" WHERE service = ?", s.opts.Service); err != nil {
		return err
	}
	if version == 0 && !dirty {
		return nil
	}
	_, err := tx.ExecContext(ctx, "INSERT INTO "+s.versions+" (service, version, dirty) VALUES (?, ?, ?)", s.opts.Service, version, dirty)
	return err
}

func (s *migrationSession) addAudit(ctx context.Context, tx *sql.Tx, f Migration, action, status string) error {
	_, err := tx.ExecContext(ctx, "INSERT INTO "+s.audit+" (service, version, filename, checksum, duration_ms, executor, action, status, started_at, finished_at) VALUES (?, ?, ?, ?, 0, ?, ?, ?, UTC_TIMESTAMP(3), UTC_TIMESTAMP(3))",
		s.opts.Service, f.Version, f.File, f.Checksum, s.opts.Executor, action, status)
	return err
}

func summarizeMigrationTables(tables []string) string {
	const limit = 5
	if len(tables) <= limit {
		return strings.Join(tables, ", ")
	}
	return fmt.Sprintf("%s and %d more", strings.Join(tables[:limit], ", "), len(tables)-limit)
}

func (s *migrationSession) baseline(ctx context.Context, st *migrationState) (MigrationResult, error) {
	v := *s.opts.Baseline
	res := MigrationResult{Version: st.current}
	if st.hasApplied {
		return res, fmt.Errorf("mysqlx: the migrations of service %s are already managed by the migration executor in this database; a baseline is only for the first adoption", s.opts.Service)
	}
	if st.dirty && !st.managed {
		return res, fmt.Errorf("%w at version %d; a dirty database cannot be baselined, repair it with the tool that recorded it", ErrMigrationDirty, st.current)
	}
	if !st.managed && st.rows > 0 && v != st.current {
		return res, fmt.Errorf("mysqlx: baseline %d does not match schema_migrations version %d", v, st.current)
	}
	if v > 0 {
		found := false
		for _, f := range s.files {
			if f.Version == v {
				found = true
			}
		}
		if !found {
			return res, fmt.Errorf("mysqlx: baseline version %d has no migration file in %s", v, s.opts.Dir)
		}
	}
	if err := s.createTables(ctx); err != nil {
		return res, err
	}
	if err := s.check(ctx); err != nil {
		return res, err
	}
	err := s.tx(ctx, func(tx *sql.Tx) error {
		// The record of another tool, adopted by this baseline.
		if _, err := tx.ExecContext(ctx, "DELETE FROM "+s.versions+" WHERE service = ''"); err != nil {
			return err
		}
		if v == 0 {
			if err := s.addAudit(ctx, tx, Migration{}, "baseline", "applied"); err != nil {
				return err
			}
		}
		for _, f := range s.files {
			if f.Version <= v {
				if err := s.addAudit(ctx, tx, f, "baseline", "applied"); err != nil {
					return err
				}
			}
		}
		return s.setVersion(ctx, tx, v, false)
	})
	if err != nil {
		return res, fmt.Errorf("mysqlx: record baseline: %w", err)
	}
	res.Version = v
	return res, nil
}

func (s *migrationSession) resolve(ctx context.Context, st *migrationState) (MigrationResult, error) {
	o := s.opts
	res := MigrationResult{Version: st.current}
	if !st.dirty {
		return res, errors.New("mysqlx: schema_migrations is not dirty; nothing to resolve")
	}
	if !st.managed {
		return res, fmt.Errorf("%w at version %d (recorded by another tool); repair it with that tool", ErrMigrationDirty, st.current)
	}
	if st.rows != 1 || o.ResolveVersion != st.current {
		return res, fmt.Errorf("mysqlx: cannot resolve version %d: the dirty version is %d", o.ResolveVersion, st.current)
	}
	if st.last == nil || st.last.version != st.current || (st.last.status != "running" && st.last.status != "failed") {
		return res, fmt.Errorf("mysqlx: dirty version %d does not match the last audit record; inspect both migration tables", st.current)
	}
	var file *Migration
	for i := range s.files {
		if s.files[i].Version == st.current {
			file = &s.files[i]
		}
	}
	if file == nil {
		return res, fmt.Errorf("mysqlx: dirty migration %d is missing from %s", st.current, s.opts.Dir)
	}
	if _, err := s.verifyFiles(st, st.current); err != nil {
		return res, err
	}
	if err := s.check(ctx); err != nil {
		return res, err
	}
	next := latestApplied(st.applied)
	record := *file
	status := "applied"
	if o.Resolve == ResolveApplied {
		next = file.Version
	} else {
		status = "reverted"
		record.Checksum = st.last.checksum
	}
	err := s.tx(ctx, func(tx *sql.Tx) error {
		if err := s.addAudit(ctx, tx, record, "resolve_"+string(o.Resolve), status); err != nil {
			return err
		}
		return s.setVersion(ctx, tx, next, false)
	})
	if err != nil {
		return res, fmt.Errorf("mysqlx: resolve dirty migration: %w", err)
	}
	res.Version = next
	return res, nil
}
