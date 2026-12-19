package supervisor

import (
	"log/slog"
	"os"
	"os/exec"
	"runtime"
	"testing"
	"time"
)

func sleepSpec(t *testing.T, name string) Spec {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("unix sleep command required")
	}
	path, err := exec.LookPath("sleep")
	if err != nil {
		t.Fatal(err)
	}
	return Spec{Name: name, Path: path, Args: []string{"8"}, Env: os.Environ()}
}

func TestStartStopAndLogs(t *testing.T) {
	host := NewHost(slog.New(slog.NewTextHandler(os.Stderr, nil)))
	defer host.Close()

	spec := sleepSpec(t, "sleeper")
	if err := host.Start(spec); err != nil {
		t.Fatalf("start: %v", err)
	}
	snap, err := host.Snapshot("sleeper", false)
	if err != nil {
		t.Fatal(err)
	}
	if !snap.Running || snap.PID <= 0 {
		t.Fatalf("expected running pid, got %+v", snap)
	}

	if err := host.Stop("sleeper"); err != nil {
		t.Fatalf("stop: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		snap, _ = host.Snapshot("sleeper", false)
		if !snap.Running {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("process still running after stop: %+v", snap)
}

func TestCapturesStdout(t *testing.T) {
	host := NewHost(slog.New(slog.NewTextHandler(os.Stderr, nil)))
	defer host.Close()

	path, err := exec.LookPath("echo")
	if err != nil {
		t.Fatal(err)
	}
	err = host.Start(Spec{Name: "echo", Path: path, Args: []string{"hello-insiw"}, Env: os.Environ()})
	if err != nil {
		// echo exits immediately; start may observe finished. Logs should still land.
		t.Logf("start returned: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		logs, logErr := host.Logs("echo")
		if logErr == nil {
			for _, line := range logs {
				if line.Text == "hello-insiw" {
					_ = host.Stop("echo")
					return
				}
			}
		}
		time.Sleep(40 * time.Millisecond)
	}
	logs, _ := host.Logs("echo")
	t.Fatalf("did not capture echo output: %+v", logs)
}
