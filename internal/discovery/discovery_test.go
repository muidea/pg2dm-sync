package discovery

import (
	"regexp"
	"strings"
	"testing"
)

func TestSanitizeSlotName(t *testing.T) {
	validRe := regexp.MustCompile(`^[a-z0-9_]{1,63}$`)

	cases := []struct {
		prefix string
		db     string
	}{
		{"pg2dm_slot_", "orders"},
		{"pg2dm_slot_", "Orders-Prod.V2"},
		{"pg2dm_slot_", strings.Repeat("long_business_database_name_", 4)},
		{"pg2dm_slot_", "my-db-1"},
		{"pg2dm_slot_", "my_db_1"},
	}

	seen := make(map[string]string)
	for _, tc := range cases {
		slot := SanitizeSlotName(tc.prefix, tc.db)
		if !validRe.MatchString(slot) {
			t.Fatalf("slot name %q for %q violates ^[a-z0-9_]{1,63}$", slot, tc.db)
		}
		if prev, dup := seen[slot]; dup {
			t.Fatalf("slot collision between %q and %q -> %q", prev, tc.db, slot)
		}
		seen[slot] = tc.db
	}

	if got := SanitizeSlotName("pg2dm_slot_", "orders"); got != "pg2dm_slot_orders" {
		t.Fatalf("simple lowercase db should stay clean, got %q", got)
	}
}

func TestFilterDatabasesAndVersionSQL(t *testing.T) {
	all := []string{"postgres", "orders", "billing", "test_qa", "test_dev"}
	got, err := FilterDatabases(all, nil, []string{"postgres", "test_.*"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != "billing" || got[1] != "orders" {
		t.Fatalf("unexpected FilterDatabases output: %v", got)
	}

	gotInc, err := FilterDatabases(all, []string{"orders", "test_qa"}, []string{"test_.*"})
	if err != nil {
		t.Fatal(err)
	}
	if len(gotInc) != 1 || gotInc[0] != "orders" {
		t.Fatalf("unexpected include+exclude output: %v", gotInc)
	}

	// PG 10-14 vs PG 15+ slot snapshot syntax (§3.2)
	if sql14 := CreateSlotSQL("s1", 140011, true); !strings.Contains(sql14, "EXPORT_SNAPSHOT") {
		t.Fatalf("PG 14 must use EXPORT_SNAPSHOT, got %s", sql14)
	}
	if sql15 := CreateSlotSQL("s1", 150004, true); !strings.Contains(sql15, "(SNAPSHOT 'export')") {
		t.Fatalf("PG 15+ must use (SNAPSHOT 'export'), got %s", sql15)
	}
	if sql15No := CreateSlotSQL("s1", 150004, false); !strings.Contains(sql15No, "(SNAPSHOT 'nothing')") {
		t.Fatalf("PG 15+ noexport must use (SNAPSHOT 'nothing'), got %s", sql15No)
	}

	// PG 12 vs PG 13+ publication root flag (§3.1)
	if p12 := BuildCreatePublicationSQL("pub1", "for_all_tables", 120010); strings.Contains(p12, "publish_via_partition_root") {
		t.Fatalf("PG 12 must omit publish_via_partition_root, got %s", p12)
	}
	if p13 := BuildCreatePublicationSQL("pub1", "for_all_tables", 130000); !strings.Contains(p13, "publish_via_partition_root = true") {
		t.Fatalf("PG 13+ must enable publish_via_partition_root, got %s", p13)
	}
	if e12 := BuildCreatePublicationSQL("pub1", "explicit_tables", 120010); strings.Contains(e12, "FOR ALL TABLES") || strings.Contains(e12, "publish_via_partition_root") {
		t.Fatalf("explicit_tables PG 12 unexpected SQL: %s", e12)
	}
	if e13 := BuildCreatePublicationSQL("pub1", "explicit_tables", 130000); strings.Contains(e13, "FOR ALL TABLES") || !strings.Contains(e13, "publish_via_partition_root = true") {
		t.Fatalf("explicit_tables PG 13+ must enable publish_via_partition_root without FOR ALL TABLES: %s", e13)
	}
}
