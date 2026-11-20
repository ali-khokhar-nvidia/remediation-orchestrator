// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/dynamic"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

const (
	resourceExportFileSourceName = "kubernetes-resource-export"
	resourceExportPageSize       = 50
)

type resourceExportArgs struct {
	ClusterName   string `json:"cluster_name"`
	Resource      string `json:"resource"`
	Namespace     string `json:"namespace,omitempty"`
	Name          string `json:"name,omitempty"`
	NodeName      string `json:"node_name,omitempty"`
	LabelSelector string `json:"label_selector,omitempty"`
	ObjectName    string `json:"object_name,omitempty"`
	ObjectKind    string `json:"object_kind,omitempty"`
	ObjectUID     string `json:"object_uid,omitempty"`
}

type resourceExportFileSource struct{ activities *Activities }

type resourceExportReader struct {
	*io.PipeReader
	cancel context.CancelFunc
}

// File references select live data at consumption time; no resource body is
// fetched while Starlark constructs a reference or stored inside that reference.
func newResourceExportFile(args resourceExportArgs) (*scriptrt.File, error) {
	if _, _, err := validateResourceExport(args); err != nil {
		return nil, err
	}
	ref, err := json.Marshal(args)
	if err != nil {
		return nil, fmt.Errorf("couldn't encode resource export reference: %w", err)
	}
	fingerprint := sha256.Sum256(ref)
	name := args.Name
	if name == "" {
		name = "selection"
	}
	return scriptrt.NewFile(fmt.Sprintf("%s-%.63s-%x.json", args.Resource, name, fingerprint[:12]), resourceExportFileSourceName, string(ref)), nil
}

// Only these fixed resource types may be read through an export reference,
// including when a consumer supplies a reference without using the bindings.
func validateResourceExport(args resourceExportArgs) (schema.GroupVersionResource, string, error) {
	var gvr schema.GroupVersionResource
	var kind string
	switch args.Resource {
	case "pods":
		gvr, kind = schema.GroupVersionResource{Version: "v1", Resource: "pods"}, "Pod"
	case "daemonsets":
		gvr, kind = schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "daemonsets"}, "DaemonSet"
	case "nodes":
		gvr, kind = schema.GroupVersionResource{Version: "v1", Resource: "nodes"}, "Node"
	case "events":
		gvr, kind = schema.GroupVersionResource{Version: "v1", Resource: "events"}, "Event"
	default:
		return gvr, kind, invalidDiagnosticArgs("unsupported resource export")
	}
	if args.ClusterName == "" {
		return gvr, kind, invalidDiagnosticArgs("cluster context is required")
	}
	if args.Namespace != "" && len(validation.IsDNS1123Label(args.Namespace)) != 0 {
		return gvr, kind, invalidDiagnosticArgs("invalid namespace")
	}
	if args.Name != "" && len(validation.IsDNS1123Subdomain(args.Name)) != 0 {
		return gvr, kind, invalidDiagnosticArgs("invalid resource name")
	}
	if args.Resource == "nodes" && (args.Name == "" || args.Namespace != "") {
		return gvr, kind, invalidDiagnosticArgs("node export requires a name and no namespace")
	}
	if args.Resource == "daemonsets" && (args.Namespace == "" || args.Name != "") {
		return gvr, kind, invalidDiagnosticArgs("DaemonSet export requires a namespace and no resource name")
	}
	if args.Resource == "pods" && args.Name != "" && args.Namespace == "" {
		return gvr, kind, invalidDiagnosticArgs("single Pod export requires a namespace")
	}
	// A label selector alone can still match the whole cluster; require a
	// namespace or node to make cross-workload collection an explicit scope.
	if args.Resource == "pods" && args.Namespace == "" && args.NodeName == "" {
		return gvr, kind, invalidDiagnosticArgs("Pod export requires a namespace or node")
	}
	if args.NodeName != "" && (args.Resource != "pods" || args.Name != "" || len(validation.IsDNS1123Subdomain(args.NodeName)) != 0) {
		return gvr, kind, invalidDiagnosticArgs("node filter requires a valid node name and a Pod list export")
	}
	if args.Name != "" && args.LabelSelector != "" {
		return gvr, kind, invalidDiagnosticArgs("label_selector is only supported for list exports")
	}
	if args.Resource == "events" {
		// Node events can span namespaces, but must still identify one resource
		// instance. Namespace-scoped exports also support incident discovery.
		if args.Namespace == "" && args.ObjectUID == "" {
			return gvr, kind, invalidDiagnosticArgs("event export requires a namespace or object_uid")
		}
		if args.Name != "" || args.LabelSelector != "" {
			return gvr, kind, invalidDiagnosticArgs("event export requires involved-object filters instead of resource names or labels")
		}
	} else if args.ObjectName != "" || args.ObjectKind != "" || args.ObjectUID != "" {
		return gvr, kind, invalidDiagnosticArgs("involved-object filters require an event export")
	}
	return gvr, kind, nil
}

func (s *resourceExportFileSource) OpenFile(ctx context.Context, _ string, internalID string) (io.ReadCloser, error) {
	var args resourceExportArgs
	if err := json.Unmarshal([]byte(internalID), &args); err != nil {
		return nil, invalidDiagnosticArgs("invalid resource export reference")
	}
	gvr, kind, err := validateResourceExport(args)
	if err != nil {
		return nil, err
	}
	// Kubernetes selector parsing belongs at the activity boundary: its error
	// construction uses map iteration, which is unsuitable for workflow replay.
	if _, selectorErr := labels.Parse(args.LabelSelector); selectorErr != nil {
		return nil, invalidDiagnosticArgs("invalid label_selector: " + selectorErr.Error())
	}
	if s.activities == nil {
		return nil, fmt.Errorf("Kubernetes resource export source is not configured")
	}
	client, err := s.activities.DynamicClientForContext(args.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get Kubernetes client: %w", err)
	}
	resource := client.Resource(gvr).Namespace(args.Namespace)
	readCtx, cancel := context.WithCancel(ctx)
	reader, writer := io.Pipe()
	go func() {
		defer cancel()
		writer.CloseWithError(writeResourceExport(readCtx, writer, resource, args, gvr, kind))
	}()
	return &resourceExportReader{PipeReader: reader, cancel: cancel}, nil
}

func (r *resourceExportReader) Read(p []byte) (int, error) {
	n, err := r.PipeReader.Read(p)
	// Multipart consumers distinguish their final short chunk from a broken
	// source by direct equality with io.ErrUnexpectedEOF.
	if err != nil && err != io.EOF {
		err = fmt.Errorf("reading Kubernetes resource export: %w", err)
	}
	return n, err
}

func (r *resourceExportReader) Close() error {
	r.cancel()
	return r.PipeReader.Close()
}

func writeResourceExport(ctx context.Context, writer io.Writer, resource dynamic.ResourceInterface, args resourceExportArgs, gvr schema.GroupVersionResource, kind string) error {
	if args.Name != "" {
		object, err := resource.Get(ctx, args.Name, metav1.GetOptions{})
		if err != nil {
			return wrapDiagnosticReadError(err, "couldn't export %s %s", args.Resource, args.Name)
		}
		return json.NewEncoder(writer).Encode(object.Object)
	}
	options := metav1.ListOptions{LabelSelector: args.LabelSelector, Limit: resourceExportPageSize}
	if args.NodeName != "" {
		options.FieldSelector = fields.OneTermEqualSelector("spec.nodeName", args.NodeName).String()
	}
	if args.Resource == "events" {
		selectors := []fields.Selector{}
		for _, filter := range []struct{ key, value string }{
			{"involvedObject.name", args.ObjectName},
			{"involvedObject.kind", args.ObjectKind},
			{"involvedObject.uid", args.ObjectUID},
		} {
			if filter.value != "" {
				selectors = append(selectors, fields.OneTermEqualSelector(filter.key, filter.value))
			}
		}
		options.FieldSelector = fields.AndSelectors(selectors...).String()
	}
	started := false
	firstItem := true
	version := ""
	seenTokens := make(map[string]bool)
	for {
		page, err := resource.List(ctx, options)
		if err != nil {
			return wrapDiagnosticReadError(err, "couldn't export %s", args.Resource)
		}
		if !started {
			version = page.GetResourceVersion()
			metadata, err := json.Marshal(map[string]string{"resourceVersion": version})
			if err != nil {
				return fmt.Errorf("couldn't encode export metadata: %w", err)
			}
			if _, err := fmt.Fprintf(writer, `{"apiVersion":%q,"kind":%q,"metadata":%s,"items":[`, gvr.GroupVersion().String(), kind+"List", metadata); err != nil {
				return err
			}
			started = true
		} else if page.GetResourceVersion() != version {
			return invalidDiagnosticArgs("resource version changed during export; restart the collection")
		}
		for _, item := range page.Items {
			if !firstItem {
				if _, err := io.WriteString(writer, ","); err != nil {
					return err
				}
			}
			if err := json.NewEncoder(writer).Encode(item.Object); err != nil {
				return err
			}
			firstItem = false
		}
		if page.GetContinue() == "" {
			_, err := io.WriteString(writer, "]}\n")
			return err
		}
		if seenTokens[page.GetContinue()] {
			return invalidDiagnosticArgs("resource export pagination did not advance")
		}
		seenTokens[page.GetContinue()] = true
		options.Continue = page.GetContinue()
	}
}
