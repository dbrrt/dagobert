package shell

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dbrrt/dagobert/internal/engine"
)

func TestExecutePassesInputsOnStdin(t *testing.T) {
	out, err := Executor{}.Execute(context.Background(), engine.Request{
		With:   map[string]any{"command": "cat"},
		Inputs: map[string]string{"a": "$(echo injected)"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"a":"$(echo injected)"}`; out != want {
		t.Fatalf("output = %q, want %q", out, want)
	}
}

func TestExecuteReportsStderr(t *testing.T) {
	_, err := Executor{}.Execute(context.Background(), engine.Request{
		With: map[string]any{"command": "echo broken >&2; exit 3"},
	})
	if err == nil || !strings.Contains(err.Error(), "exit status 3: broken") {
		t.Fatalf("err = %v", err)
	}
}

func TestExecuteCancellationKillsChildProcesses(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "marker")
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := Executor{}.Execute(ctx, engine.Request{With: map[string]any{
		"command": "(sleep 1; touch '" + marker + "') & wait",
	}})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want deadline exceeded", err)
	}
	time.Sleep(1500 * time.Millisecond)
	if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("child process survived cancellation (stat err = %v)", err)
	}
}

func TestValidate(t *testing.T) {
	for name, with := range map[string]map[string]any{
		"missing":     nil,
		"blank":       {"command": " "},
		"wrong type":  {"command": 1},
		"unknown key": {"command": "true", "cmd": "x"},
	} {
		if err := (Executor{}).Validate(with); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}
