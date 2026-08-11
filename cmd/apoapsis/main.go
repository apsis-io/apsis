// Command apoapsis bundles kube-apiserver (sqlstore-backed, via
// cmd/kube-apiserver-sqlite/app), kube-scheduler, and kube-controller-manager
// into a single binary, dispatched as subcommands — mirroring the
// old hyperkube/k3s pattern, but for this repo's native SQLite storage
// swap instead of an etcd-API emulation shim.
//
// Each subcommand is the real, unmodified component: apoapsis doesn't fork
// or reimplement any of scheduler/controller-manager/apiserver logic, it
// just gives operators one binary to deploy instead of three.
package main

import (
	"os"

	"github.com/spf13/cobra"

	"k8s.io/component-base/cli"

	apiserverapp "k8s.io/kubernetes/cmd/kube-apiserver-sqlite/app"
	cmapp "k8s.io/kubernetes/cmd/kube-controller-manager/app"
	schedulerapp "k8s.io/kubernetes/cmd/kube-scheduler/app"
)

func main() {
	root := &cobra.Command{
		Use:   "apoapsis",
		Short: "Single-binary control plane: kube-apiserver (sqlstore-backed) + kube-scheduler + kube-controller-manager",
	}
	root.AddCommand(
		lazy("apiserver", "kube-apiserver, storing objects in SQLite via sqlstore instead of etcd",
			apiserverapp.NewSQLiteAPIServerCommand),
		lazy("scheduler", "kube-scheduler, unmodified",
			func() *cobra.Command { return schedulerapp.NewSchedulerCommand() }),
		lazy("controller-manager", "kube-controller-manager, unmodified",
			cmapp.NewControllerManagerCommand),
	)

	if err := root.Execute(); err != nil {
		os.Exit(1)
	}
}

// lazy wraps a real component command constructor behind a placeholder
// subcommand, so the constructor only runs for whichever one of
// apiserver/scheduler/controller-manager was actually selected on argv.
// This matters because building all three real commands eagerly at process
// startup (e.g. so root's own --help could list full per-command detail)
// would call all three constructors regardless of which subcommand was
// invoked — and at least one of them (apiserver, via
// genericapiserver.SetupSignalContext) touches process-global state that
// panics if set up more than once per process. Deferring construction until
// the specific subcommand's RunE fires means only one constructor — and
// thus only one such call — ever executes per process lifetime, same as
// each component's own standalone main().
func lazy(use, short string, construct func() *cobra.Command) *cobra.Command {
	return &cobra.Command{
		Use:                use,
		Short:              short,
		DisableFlagParsing: true, // let the real command parse its own flags once constructed
		RunE: func(cmd *cobra.Command, args []string) error {
			real := construct()
			real.SetArgs(args)
			// cli.Run mirrors what that component's own standalone main()
			// does (logs.InitLogs wiring, flag normalization, error
			// printing/exit-code conventions) — os.Exit here rather than
			// propagating an error keeps that exact behavior instead of
			// routing it back through root's own, simpler error handling.
			os.Exit(cli.Run(real))
			return nil // unreachable
		},
	}
}
