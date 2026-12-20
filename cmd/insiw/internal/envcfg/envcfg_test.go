package envcfg

import "testing"

func TestRequireLoopback(t *testing.T) {
	if err := requireLoopback("127.0.0.1:4173"); err != nil {
		t.Fatal(err)
	}
	if err := requireLoopback("0.0.0.0:4173"); err == nil {
		t.Fatal("expected rejection of non-loopback bind")
	}
}
