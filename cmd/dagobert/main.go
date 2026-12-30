// Command dagobert validates and runs DAG workflows.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/dbrrt/dagobert/internal/engine"
	"github.com/dbrrt/dagobert/internal/executor/shell"
	"github.com/dbrrt/dagobert/internal/workflow"
)

const usage = `usage:
  dagobert validate <workflow.yaml>
  dagobert run [-concurrency N] <workflow.yaml>
`

var errUsage = errors.New("invalid usage")

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	err := cli(ctx, os.Args[1:], os.Stdout, os.Stderr)
	switch {
	case errors.Is(err, errUsage):
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	case err != nil:
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// cli writes results to stdout and logs to stderr, so output stays pipeable.
func cli(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return errUsage
	}
	command := args[0]
	if command != "validate" && command != "run" {
		return errUsage
	}

	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	concurrency := 4
	if command == "run" {
		flags.IntVar(&concurrency, "concurrency", concurrency, "maximum nodes running at once")
	}
	if err := flags.Parse(args[1:]); err != nil || flags.NArg() != 1 || concurrency < 1 {
		return errUsage
	}

	wf, err := workflow.Load(flags.Arg(0))
	if err != nil {
		return err
	}
	eng := &engine.Engine{
		Executors:   map[string]engine.Executor{"shell": shell.Executor{}},
		Concurrency: concurrency,
		Logger:      slog.New(slog.NewTextHandler(stderr, nil)),
	}

	if command == "validate" {
		if _, err := eng.Validate(wf); err != nil {
			return err
		}
		fmt.Fprintf(stdout, "%s: valid (%d nodes)\n", wf.Name, len(wf.Nodes))
		return nil
	}

	results, runErr := eng.Run(ctx, wf)
	if results != nil {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(results); err != nil {
			return errors.Join(runErr, err)
		}
	}
	return runErr
}
