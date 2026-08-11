/*
Copyright 2016 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package server

import (
	"context"
	"fmt"
	"io"
	"net"

	"github.com/spf13/cobra"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"
	"k8s.io/apiserver/pkg/endpoints/openapi"
	genericapiserver "k8s.io/apiserver/pkg/server"
	genericoptions "k8s.io/apiserver/pkg/server/options"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	basecompatibility "k8s.io/component-base/compatibility"
	baseversion "k8s.io/component-base/version"
	netutils "k8s.io/utils/net"

	"github.com/apsis-io/apsis/storage-sql/sqlstore"
	"github.com/apsis-io/apsis/storage-sql/wardle/apis/wardle/v1alpha1"
	"github.com/apsis-io/apsis/storage-sql/wardle/apiserver"
	sampleopenapi "github.com/apsis-io/apsis/storage-sql/wardle/generated/openapi"
)

const defaultStoragePrefix = "/registry/wardle.example.com"

// WardleServerOptions contains state for master/api server.
//
// This is a trimmed-down copy of k8s.io/sample-apiserver's own
// WardleServerOptions: the upstream version also demonstrates an admission
// plugin (BanFlunder) and KEP-4330 compatibility-version wiring, neither of
// which has anything to do with proving the storage.Interface backend, so
// both are dropped here to keep this to the one seam that matters —
// RecommendedOptions normally wires RESTOptionsGetter to etcd via its Etcd
// suboption; here it's wired to sqlstore instead (see restoptions.go and
// Config below).
type WardleServerOptions struct {
	RecommendedOptions *genericoptions.RecommendedOptions

	// SQLiteFile is where the sqlstore-backed storage.Interface persists
	// data; ":memory:" for an ephemeral store.
	SQLiteFile string

	StdOut io.Writer
	StdErr io.Writer

	AlternateDNS []string
}

// NewWardleServerOptions returns a new WardleServerOptions.
func NewWardleServerOptions(out, errOut io.Writer) *WardleServerOptions {
	o := &WardleServerOptions{
		RecommendedOptions: genericoptions.NewRecommendedOptions(
			defaultStoragePrefix,
			apiserver.Codecs.LegacyCodec(v1alpha1.SchemeGroupVersion),
		),
		SQLiteFile: "wardle.db",
		StdOut:     out,
		StdErr:     errOut,
	}
	o.RecommendedOptions.Etcd.StorageConfig.EncodeVersioner = runtime.NewMultiGroupVersioner(v1alpha1.SchemeGroupVersion, schema.GroupKind{Group: v1alpha1.GroupName})
	// This binary has no "core" hub cluster to delegate authn/authz to (unlike
	// a real aggregated API server sitting behind kube-apiserver) — fall back
	// to trusting --client-ca-file alone. AlwaysAllowGroups already defaults
	// to ["system:masters"], matching the dev client cert's O=system:masters.
	o.RecommendedOptions.Authentication.RemoteKubeConfigFileOptional = true
	o.RecommendedOptions.Authorization.RemoteKubeConfigFileOptional = true
	// CoreAPIOptions has no such optional mode at all — ApplyTo unconditionally
	// requires --kubeconfig or a working in-cluster config to build a shared
	// informer factory for core Kubernetes resources, which this standalone
	// binary (no hub cluster) has no use for anyway. nil is its documented
	// "unconfigured" state (ApplyTo/AddFlags/Validate all guard on it).
	o.RecommendedOptions.CoreAPI = nil
	// AdmissionOptions.ApplyTo requires a real core-cluster informer/client
	// too (for plugins like NamespaceLifecycle that watch Namespace objects
	// there) — same reasoning as CoreAPI above, and equally nil-safe.
	o.RecommendedOptions.Admission = nil
	return o
}

// NewCommandStartWardleServer provides a CLI handler for 'start master' command
// with a default WardleServerOptions.
func NewCommandStartWardleServer(ctx context.Context, defaults *WardleServerOptions) *cobra.Command {
	o := *defaults
	cmd := &cobra.Command{
		Short: "Launch a wardle API server backed by SQLite instead of etcd",
		Long:  "Launch a wardle API server backed by SQLite instead of etcd",
		RunE: func(c *cobra.Command, args []string) error {
			if err := o.Complete(); err != nil {
				return err
			}
			if err := o.Validate(args); err != nil {
				return err
			}
			if err := o.RunWardleServer(c.Context()); err != nil {
				return err
			}
			return nil
		},
	}
	cmd.SetContext(ctx)

	flags := cmd.Flags()
	o.RecommendedOptions.AddFlags(flags)
	flags.StringVar(&o.SQLiteFile, "storage-sqlite-file", o.SQLiteFile,
		"Path to the SQLite database file backing storage (use \":memory:\" for an ephemeral store). "+
			"--etcd-servers is ignored; this replaces it.")

	return cmd
}

// Validate validates WardleServerOptions. Deliberately does not call
// o.RecommendedOptions.Etcd.Validate() — Config() below never applies the
// Etcd suboption, so requiring --etcd-servers would be validating a flag
// this binary doesn't use.
func (o WardleServerOptions) Validate(args []string) error {
	errors := []error{}
	errors = append(errors, o.RecommendedOptions.SecureServing.Validate()...)
	errors = append(errors, o.RecommendedOptions.Authentication.Validate()...)
	errors = append(errors, o.RecommendedOptions.Authorization.Validate()...)
	errors = append(errors, o.RecommendedOptions.Audit.Validate()...)
	errors = append(errors, o.RecommendedOptions.Features.Validate()...)
	errors = append(errors, o.RecommendedOptions.CoreAPI.Validate()...)
	errors = append(errors, o.RecommendedOptions.Admission.Validate()...)
	errors = append(errors, o.RecommendedOptions.EgressSelector.Validate()...)
	errors = append(errors, o.RecommendedOptions.Traces.Validate()...)
	return utilerrors.NewAggregate(errors)
}

// Complete fills in fields required to have valid data.
func (o *WardleServerOptions) Complete() error {
	return nil
}

// Config returns config for the api server given WardleServerOptions.
func (o *WardleServerOptions) Config() (*apiserver.Config, error) {
	// TODO have a "real" external address
	if err := o.RecommendedOptions.SecureServing.MaybeDefaultWithSelfSignedCerts("localhost", o.AlternateDNS, []net.IP{netutils.ParseIPSloppy("127.0.0.1")}); err != nil {
		return nil, fmt.Errorf("error creating self-signed certificates: %v", err)
	}

	serverConfig := genericapiserver.NewRecommendedConfig(apiserver.Codecs)

	serverConfig.OpenAPIConfig = genericapiserver.DefaultOpenAPIConfig(sampleopenapi.GetOpenAPIDefinitions, openapi.NewDefinitionNamer(apiserver.Scheme))
	serverConfig.OpenAPIConfig.Info.Title = "Wardle"
	serverConfig.OpenAPIConfig.Info.Version = "0.1"

	serverConfig.OpenAPIV3Config = genericapiserver.DefaultOpenAPIV3Config(sampleopenapi.GetOpenAPIDefinitions, openapi.NewDefinitionNamer(apiserver.Scheme))
	serverConfig.OpenAPIV3Config.Info.Title = "Wardle"
	serverConfig.OpenAPIV3Config.Info.Version = "0.1"

	// Upstream sample-apiserver derives this from a whole ComponentGlobalsRegistry
	// (KEP-4330 compatibility versions), which exists to demo per-component
	// emulation-version wiring unrelated to the storage backend. Config.Complete
	// still requires a non-nil EffectiveVersion (it calls .EmulationVersion() on
	// it unconditionally), so this is the minimal way to satisfy that.
	serverConfig.EffectiveVersion = basecompatibility.NewEffectiveVersionFromString(baseversion.DefaultKubeBinaryVersion, "", "")

	db, err := sqlstore.Open(context.Background(), o.SQLiteFile)
	if err != nil {
		return nil, fmt.Errorf("opening sqlite storage at %q: %w", o.SQLiteFile, err)
	}

	if err := applyRecommendedOptionsWithSQLiteStorage(o.RecommendedOptions, serverConfig, db); err != nil {
		return nil, err
	}

	config := &apiserver.Config{
		GenericConfig: serverConfig,
		ExtraConfig:   apiserver.ExtraConfig{},
	}
	return config, nil
}

// applyRecommendedOptionsWithSQLiteStorage mirrors
// (*genericoptions.RecommendedOptions).ApplyTo, with one change: instead of
// calling o.Etcd.ApplyTo (which wires RESTOptionsGetter to an etcd3
// factory), it sets serverConfig.RESTOptionsGetter to a
// sqlstore.RESTOptionsGetter directly. Every other suboption (secure
// serving, auth, audit, admission, ...) is applied exactly as
// RecommendedOptions would.
func applyRecommendedOptionsWithSQLiteStorage(o *genericoptions.RecommendedOptions, config *genericapiserver.RecommendedConfig, db *sqlstore.DB) error {
	config.Config.RESTOptionsGetter = sqlstore.NewRESTOptionsGetter(
		db,
		o.Etcd.StorageConfig.Prefix,
		o.Etcd.StorageConfig.Codec,
		o.Etcd.StorageConfig.EncodeVersioner,
	)
	if err := o.EgressSelector.ApplyTo(&config.Config); err != nil {
		return err
	}
	if err := o.Traces.ApplyTo(config.Config.EgressSelector, &config.Config); err != nil {
		return err
	}
	if err := o.SecureServing.ApplyToConfig(&config.Config); err != nil {
		return err
	}
	if err := o.Authentication.ApplyTo(&config.Config.Authentication, config.SecureServing, config.OpenAPIConfig); err != nil {
		return err
	}
	if err := o.Authorization.ApplyTo(&config.Config.Authorization); err != nil {
		return err
	}
	if err := o.Audit.ApplyTo(&config.Config); err != nil {
		return err
	}
	if err := o.CoreAPI.ApplyTo(config); err != nil {
		return err
	}
	var kubeClient kubernetes.Interface
	var dynamicClient dynamic.Interface
	if config.ClientConfig != nil {
		var err error
		kubeClient, err = kubernetes.NewForConfig(config.ClientConfig)
		if err != nil {
			return err
		}
		dynamicClient, err = dynamic.NewForConfig(config.ClientConfig)
		if err != nil {
			return err
		}
	}
	if err := o.Features.ApplyTo(&config.Config, kubeClient, config.SharedInformerFactory); err != nil {
		return err
	}
	initializers, err := o.ExtraAdmissionInitializers(config)
	if err != nil {
		return err
	}
	if err := o.Admission.ApplyTo(&config.Config, config.SharedInformerFactory, kubeClient, dynamicClient, o.FeatureGate,
		config.EffectiveVersion, initializers...); err != nil {
		return err
	}
	return nil
}

// RunWardleServer starts a new WardleServer given WardleServerOptions
func (o WardleServerOptions) RunWardleServer(ctx context.Context) error {
	config, err := o.Config()
	if err != nil {
		return err
	}

	server, err := config.Complete().New()
	if err != nil {
		return err
	}

	// No PostStartHook starting a SharedInformerFactory here: CoreAPI is nil
	// (see NewWardleServerOptions), so there's no core-cluster informer to
	// start — this binary's only informers would be for the wardle types
	// themselves, which nothing here currently needs either.
	return server.GenericAPIServer.PrepareRun().RunWithContext(ctx)
}
