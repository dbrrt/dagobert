// Package shell runs workflow nodes as local shell commands on Unix systems.
package shell

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"syscall"
	"time"

	"github.com/dbrrt/dagobert/internal/engine"
)

// Executor runs with.command through sh. Upstream outputs arrive on stdin as
// a JSON object keyed by node ID; they are never interpolated into the
// command, so an upstream output cannot inject shell code.
type Executor struct{}

var _ engine.Executor = Executor{}

func (Executor) Validate(with map[string]any) error {
	_, err := command(with)
	return err
}

func (Executor) Execute(ctx context.Context, req engine.Request) (string, error) {
	script, err := command(req.With)
	if err != nil {
		return "", err
	}
	stdin, err := json.Marshal(req.Inputs)
	if err != nil {
		return "", err
	}

	var stdout, stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, "sh", "-c", script)
	cmd.Stdin = bytes.NewReader(stdin)
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	// Run in a separate process group so that cancelling also kills the
	// processes the script started, not just sh.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	// Do not wait forever on detached processes that keep the pipes open.
	cmd.WaitDelay = time.Second

	err = cmd.Run()
	output := strings.TrimRight(stdout.String(), "\n")
	if err != nil {
		if ctx.Err() != nil {
			return output, ctx.Err()
		}
		if msg := strings.TrimSpace(stderr.String()); msg != "" {
			return output, fmt.Errorf("%w: %s", err, msg)
		}
		return output, err
	}
	return output, nil
}

func command(with map[string]any) (string, error) {
	for key := range with {
		if key != "command" {
			return "", fmt.Errorf("shell: unknown option %q", key)
		}
	}
	script, ok := with["command"].(string)
	if !ok || strings.TrimSpace(script) == "" {
		return "", errors.New(`shell: "command" must be a non-empty string`)
	}
	return script, nil
}
