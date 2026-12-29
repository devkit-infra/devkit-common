package mysqlx

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

func TestLoadMigrationsSQLContent(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		want string
	}{
		{"line comment", "-- nothing\n", "no executable SQL"},
		{"hash comment", "# nothing", "no executable SQL"},
		{"block comment", "/* nothing\n here */\n", "no executable SQL"},
		{"mixed comments", "\ufeff-- one\r\n/* two */ # three\n;", "no executable SQL"},
		{"semicolons", " ; ;\n", "no executable SQL"},
		{"bare dashes", "--", "no executable SQL"},
		{"optimizer hint", "/*+ MAX_EXECUTION_TIME(1000) */", "no executable SQL"},
		{"mariadb comment", "/*M!100100 SELECT 1 */", "no executable SQL"},
		{"empty executable comment", "/*!80000 */", "no executable SQL"},
		{"delimiter", "DELIMITER $$\nCREATE PROCEDURE p() BEGIN SELECT 1; END$$\nDELIMITER ;\n", "DELIMITER"},
		{"lowercase delimiter", "select 1;\r\n  delimiter //\r\n", "DELIMITER"},
		{"delimiter after statement", "SELECT 1; DELIMITER $$", "DELIMITER"},
		{"delimiter after comments", "/* start */ -- comment\nDELIMITER $$", "DELIMITER"},
		{"delimiter in executable comment", "/*!80000 DELIMITER $$ */", "DELIMITER"},

		{"executable comment", "/*!40101 SET @migration_test = 1 */", ""},
		{"unversioned executable comment", "/*! DO 1 */;", ""},
		{"single quoted", "SELECT '-- not a comment', '# not a comment', '/* not a comment */', 'it''s', 'a\\'b';", ""},
		{"double quoted", "SELECT \"-- not a comment\", \"a\"\"b\", \"c\\\"d\";", ""},
		{"quoted identifiers", "CREATE TABLE `delimiter` (`a``--b` INT, delimiter INT);\nSELECT `a``--b`, delimiter FROM `delimiter`;", ""},
		{"delimiter in strings", "INSERT INTO t VALUES ('x;\nDELIMITER $$\n');\nSELECT \"y; DELIMITER //\";", ""},
		{"delimiter in comments", "-- DELIMITER $$\n# DELIMITER //\n/*\nDELIMITER ;\n*/\nSELECT 1;", ""},
		{"delimiter column", "CREATE TABLE t (\ndelimiter VARCHAR(10)\n);\nSELECT\ndelimiter\nFROM t;", ""},
		{"subtraction", "SELECT 1--1;", ""},
		{"stored procedure", "CREATE PROCEDURE p() BEGIN SELECT 1; SELECT 2; END;", ""},
		{"unterminated single quote", "SELECT 'a\\'';\nDELIMITER $$", "DELIMITER"},
		{"unterminated single quote only", "SELECT 1;\nSELECT 'abc", "line 2: unterminated"},
		{"unterminated double quote", "SELECT \"abc", "unterminated"},
		{"unterminated identifier", "SELECT `abc", "unterminated"},
		{"trailing backslash", "SELECT 'abc\\", "unterminated"},
		{"no backslash escapes", "SET SESSION sql_mode = 'NO_BACKSLASH_ESCAPES';\nSELECT 'a\\';\n-- trailing comment", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "000001_init.up.sql")
			if err := os.WriteFile(path, []byte(tc.body), 0o644); err != nil {
				t.Fatal(err)
			}
			got, err := LoadMigrations(dir)
			if tc.want != "" {
				if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "000001_init.up.sql") {
					t.Fatalf("got %v, want error containing %q", err, tc.want)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != 1 || got[0].sql != strings.TrimPrefix(tc.body, "\ufeff") {
				t.Fatalf("migration content changed: %+v", got)
			}
		})
	}
}

func TestMigrateExecutableCommentsAndRejectedFiles(t *testing.T) {
	f := newMigrationFixture(t)
	f.file("1_init.up.sql", "/*!80000 CREATE TABLE thing (id INT PRIMARY KEY, delimiter VARCHAR(64)) */;")
	f.file("2_seed.up.sql", "-- seed\nINSERT INTO thing VALUES (1, '-- # /* x */');\n")
	f.file("3_bad.up.sql", "-- only a comment\n")

	_, err := f.run(MigrationOptions{})
	if err == nil || !strings.Contains(err.Error(), "no executable SQL") {
		t.Fatalf("comment-only migration: %v", err)
	}
	if n := f.count("SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE()"); n != 0 {
		t.Fatalf("rejected migration created %d tables", n)
	}

	f.file("3_bad.up.sql", "DELIMITER $$\nSELECT 1$$\n")
	if _, err := f.run(MigrationOptions{}); err == nil || !strings.Contains(err.Error(), "DELIMITER") {
		t.Fatalf("delimiter migration: %v", err)
	}
	if n := f.count("SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE()"); n != 0 {
		t.Fatalf("rejected migration created %d tables", n)
	}

	f.file("3_bad.up.sql", "/*! DO 1 */")
	f.mustRun(MigrationOptions{})
	f.state(3, false)
	if r := f.mustRun(MigrationOptions{}); len(r.Applied) != 0 {
		t.Fatalf("applied migrations ran again: %+v", r)
	}
}

func TestMigrateWarnsWhenFailureAuditCannotBeWritten(t *testing.T) {
	for _, mode := range []string{"lost lock", "audit update", "cancelled"} {
		t.Run(mode, func(t *testing.T) {
			f := newMigrationFixture(t)
			zero := int64(0)
			f.file("1_init.up.sql", "SELECT 1;")
			f.mustRun(MigrationOptions{Baseline: &zero})
			logs := zlogtest.Capture(t)
			ctx := context.Background()
			switch mode {
			case "lost lock":
				f.file("2_fail.up.sql", "DO RELEASE_ALL_LOCKS();")
			case "audit update":
				f.exec("CREATE TRIGGER reject_failure BEFORE UPDATE ON schema_migrations_audit FOR EACH ROW BEGIN IF NEW.status = 'failed' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'audit unavailable'; END IF; END")
				f.file("2_fail.up.sql", "SELECT * FROM missing_table;")
			case "cancelled":
				f.file("2_fail.up.sql", "SELECT SLEEP(10);")
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, 500*time.Millisecond)
				defer cancel()
			}
			_, err := Migrate(ctx, f.target, MigrationOptions{Service: f.service, Dir: f.dir})
			if !errors.Is(err, ErrMigrationDirty) {
				t.Fatalf("want dirty migration, got %v", err)
			}
			f.state(2, true)
			if !logs.Has("WARN", "could not record migration failure in audit table") {
				t.Fatalf("missing warning: %s", logs)
			}
		})
	}
}
