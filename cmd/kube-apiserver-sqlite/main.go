// Command kube-apiserver-sqlite is core kube-apiserver (real Pods, Services,
// Deployments, ...) wired to sqlstore instead of etcd, following the exact
// same seam as storage-sql/wardle but for the real control plane rather than
// an aggregated demo API server.
//
// This is a thin wrapper, not a fork: it reuses k8s.io/kubernetes/cmd/kube-apiserver/app
// verbatim for flag parsing/options completion, and only inserts one step —
// swapping the RESTOptionsGetter — between app.NewConfig and Config.Complete,
// mirroring app.Run (cmd/kube-apiserver/app/server.go). The real logic lives
// in ./app so it can also be reused by cmd/apoapsis, which bundles this
// alongside kube-scheduler and kube-controller-manager in one binary.
package main

import (
	"os"

	"k8s.io/component-base/cli"

	"k8s.io/kubernetes/cmd/kube-apiserver-sqlite/app"
)

func main() {
	command := app.NewSQLiteAPIServerCommand()
	code := cli.Run(command)
	os.Exit(code)
}
