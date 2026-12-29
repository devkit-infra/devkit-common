package testx

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestSortMigrationFiles(t *testing.T) {
	for _, tc := range []struct {
		name     string
		in, want []string
	}{
		{
			name: "numeric",
			in:   []string{"10_last.up.sql", "2_second.up.sql", "000001_init.up.sql", "3.up.sql"},
			want: []string{"000001_init.up.sql", "2_second.up.sql", "3.up.sql", "10_last.up.sql"},
		},
		{
			name: "legacy",
			in:   []string{"seed.up.sql", "init.up.sql", "a-schema.up.sql"},
			want: []string{"a-schema.up.sql", "init.up.sql", "seed.up.sql"},
		},
		{
			name: "mixed",
			in:   []string{"z_seed.up.sql", "10_last.up.sql", "2_b.up.sql", "02_a.up.sql", "0_zero.up.sql", "99999999999999999999_big.up.sql"},
			want: []string{"0_zero.up.sql", "02_a.up.sql", "2_b.up.sql", "10_last.up.sql", "99999999999999999999_big.up.sql", "z_seed.up.sql"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			var got, want []string
			for _, f := range tc.in {
				got = append(got, filepath.Join(dir, f))
			}
			for _, f := range tc.want {
				want = append(want, filepath.Join(dir, f))
			}
			sortMigrationFiles(got)
			if !reflect.DeepEqual(got, want) {
				t.Errorf("got %v, want %v", got, want)
			}
		})
	}
}

func TestMySQLMigrationsNumericOrder(t *testing.T) {
	dir := t.TempDir()
	files := map[string]string{
		"0_init.up.sql":     "CREATE TABLE steps (id INT AUTO_INCREMENT PRIMARY KEY, name VARCHAR(32));",
		"10_last.up.sql":    "INSERT INTO steps (name) VALUES ('10');",
		"2_second.up.sql":   "INSERT INTO steps (name) VALUES ('2');",
		"02_also.up.sql":    "INSERT INTO steps (name) VALUES ('02');",
		"3.up.sql":          "INSERT INTO steps (name) VALUES ('3');",
		"z_seed.up.sql":     "INSERT INTO steps (name) VALUES ('seed');",
		"2_second.down.sql": "DROP TABLE steps;",
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	db := openMySQL(t, "order", dir, false)
	var got []string
	if err := db.Table("steps").Order("id").Pluck("name", &got).Error; err != nil {
		t.Fatal(err)
	}
	want := []string{"02", "2", "3", "10", "seed"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}
