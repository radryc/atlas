package envoy

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
)

type KubeApplyClient struct {
	dyn dynamic.Interface
}

func NewKubeApplyClient(dyn dynamic.Interface) *KubeApplyClient {
	return &KubeApplyClient{dyn: dyn}
}

var objectGVRs = map[string]schema.GroupVersionResource{
	"HTTPRoute":        {Group: "gateway.networking.k8s.io", Version: "v1", Resource: "httproutes"},
	"Backend":          {Group: "gateway.envoyproxy.io", Version: "v1alpha1", Resource: "backends"},
	"BackendTLSPolicy": {Group: "gateway.networking.k8s.io", Version: "v1alpha3", Resource: "backendtlspolicies"},
}

func (c *KubeApplyClient) Apply(ctx context.Context, objects []map[string]any) error {
	if c.dyn == nil {
		return fmt.Errorf("envoy: dynamic client is nil")
	}
	for _, obj := range objects {
		u := &unstructured.Unstructured{Object: obj}
		kind := u.GetKind()
		gvr, ok := objectGVRs[kind]
		if !ok {
			return fmt.Errorf("envoy: unsupported object kind %q", kind)
		}
		ns := u.GetNamespace()
		name := u.GetName()
		if ns == "" || name == "" {
			return fmt.Errorf("envoy: %s requires metadata.name and metadata.namespace", kind)
		}
		res := c.dyn.Resource(gvr).Namespace(ns)
		existing, err := res.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				if _, err := res.Create(ctx, u, metav1.CreateOptions{}); err != nil {
					return fmt.Errorf("envoy: create %s %s/%s: %w", kind, ns, name, err)
				}
				continue
			}
			return fmt.Errorf("envoy: get %s %s/%s: %w", kind, ns, name, err)
		}
		u.SetResourceVersion(existing.GetResourceVersion())
		if _, err := res.Update(ctx, u, metav1.UpdateOptions{}); err != nil {
			return fmt.Errorf("envoy: update %s %s/%s: %w", kind, ns, name, err)
		}
	}
	return nil
}
