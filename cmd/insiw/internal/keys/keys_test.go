package keys

import (
	"os"
	"path/filepath"
	"testing"
)

func TestStoreRoundTrip(t *testing.T) {
	dir := t.TempDir()
	store := NewStore(dir)
	if err := store.Add("myapp", "insi_abcdefghijklmnop"); err != nil {
		t.Fatal(err)
	}
	got, err := store.Get("myapp")
	if err != nil {
		t.Fatal(err)
	}
	if got.Key != "insi_abcdefghijklmnop" {
		t.Fatalf("unexpected key %s", got.Key)
	}
	list, err := store.ListPublic()
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 || list[0].Masked == got.Key {
		t.Fatalf("expected masked list, got %+v", list)
	}
	if _, err := os.Stat(filepath.Join(dir, "keys.json")); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Delete("myapp"); err != nil {
		t.Fatal(err)
	}
	list, _ = store.ListPublic()
	if len(list) != 0 {
		t.Fatalf("expected empty list, got %+v", list)
	}
}

func TestParseCreatedKey(t *testing.T) {
	stdout := "API Key Name: \x1b[36mmyapp\x1b[0m\nAPI Key:      \x1b[32minsi_secretvalue\x1b[0m\nOK\n"
	name, key, err := ParseCreatedKey(stdout)
	if err != nil {
		t.Fatal(err)
	}
	if name != "myapp" || key != "insi_secretvalue" {
		t.Fatalf("got name=%q key=%q", name, key)
	}
}
