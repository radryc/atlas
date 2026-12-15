package supply

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

type KubeConfig struct {
	Pool         string
	ClusterName  string
	Namespace    string
	HomePool     string
	HomeProbeURL string
	Kubeconfig   string
}

type KubeSource struct {
	cfg  KubeConfig
	core kubernetes.Interface
	dyn  dynamic.Interface
}

func NewKubeSource(cfg KubeConfig) (*KubeSource, error) {
	var restCfg *rest.Config
	var err error
	if cfg.Kubeconfig != "" || os.Getenv("KUBECONFIG") != "" {
		path := cfg.Kubeconfig
		if path == "" {
			path = os.Getenv("KUBECONFIG")
		}
		restCfg, err = clientcmd.BuildConfigFromFlags("", path)
	} else {
		restCfg, err = rest.InClusterConfig()
	}
	if err != nil {
		return nil, fmt.Errorf("supply: kube config: %w", err)
	}
	restCfg.QPS = 20
	restCfg.Burst = 40
	core, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		return nil, err
	}
	dyn, err := dynamic.NewForConfig(restCfg)
	if err != nil {
		return nil, err
	}
	return &KubeSource{cfg: cfg, core: core, dyn: dyn}, nil
}

func (s *KubeSource) Namespace() string                { return s.cfg.Namespace }
func (s *KubeSource) CoreClient() kubernetes.Interface { return s.core }
func (s *KubeSource) DynamicClient() dynamic.Interface { return s.dyn }

func (s *KubeSource) Collect(ctx context.Context) (Observation, error) {
	obs := Observation{Pool: s.cfg.Pool, ClusterName: s.cfg.ClusterName, ObservedAt: time.Now().UTC()}
	nodes, err := s.core.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return obs, err
	}
	for _, n := range nodes.Items {
		cpuQ := n.Status.Allocatable[corev1.ResourceCPU]
		memQ := n.Status.Allocatable[corev1.ResourceMemory]
		cpu := cpuQ.MilliValue()
		mem := memQ.Value()
		gpuQ := n.Status.Allocatable[corev1.ResourceName("nvidia.com/gpu")]
		accel := int(gpuQ.Value())
		if accel == 0 {
			amdQ := n.Status.Allocatable[corev1.ResourceName("amd.com/gpu")]
			accel = int(amdQ.Value())
		}
		var taints []string
		for _, t := range n.Spec.Taints {
			taints = append(taints, t.Key+"="+t.Value+":"+string(t.Effect))
		}
		obs.Nodes = append(obs.Nodes, Node{
			Name:             n.Name,
			AllocatableCPU:   cpu,
			AllocatableMem:   mem,
			AllocatableAccel: accel,
			Unschedulable:    n.Spec.Unschedulable,
			Taints:           taints,
			Labels:           n.Labels,
		})
	}

	ns := s.cfg.Namespace
	podOpts := metav1.ListOptions{}
	pods, err := s.core.CoreV1().Pods(ns).List(ctx, podOpts)
	if err != nil {
		return obs, err
	}
	podByKey := map[string]Pod{}
	for _, p := range pods.Items {
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		var reqCPU, reqMem int64
		var reqAccel int
		for _, c := range p.Spec.Containers {
			if q, ok := c.Resources.Requests[corev1.ResourceCPU]; ok {
				reqCPU += q.MilliValue()
			}
			if q, ok := c.Resources.Requests[corev1.ResourceMemory]; ok {
				reqMem += q.Value()
			}
			if q, ok := c.Resources.Requests[corev1.ResourceName("nvidia.com/gpu")]; ok {
				reqAccel += int(q.Value())
			}
		}
		ready := false
		for _, cond := range p.Status.Conditions {
			if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
				ready = true
			}
		}
		po := Pod{
			Name: p.Name, Namespace: p.Namespace, NodeName: p.Spec.NodeName,
			Phase: string(p.Status.Phase), CreatedAt: p.CreationTimestamp.Time,
			Labels: p.Labels, Ready: ready,
			RequestsCPU: reqCPU, RequestsMem: reqMem, RequestsAccel: reqAccel,
		}
		obs.Pods = append(obs.Pods, po)
		podByKey[p.Namespace+"/"+p.Name] = po
	}

	deployments, err := s.core.AppsV1().Deployments(ns).List(ctx, metav1.ListOptions{})
	if err == nil {
		for _, d := range deployments.Items {
			labels := map[string]string{}
			for k, v := range d.Labels {
				labels[k] = v
			}
			for k, v := range d.Spec.Template.Labels {
				labels[k] = v
			}
			replicas := int32(1)
			if d.Spec.Replicas != nil {
				replicas = *d.Spec.Replicas
			}
			obs.Deployments = append(obs.Deployments, Deployment{
				Name:          d.Name,
				Namespace:     d.Namespace,
				Labels:        labels,
				Replicas:      int(replicas),
				ReadyReplicas: int(d.Status.ReadyReplicas),
			})
		}
	}

	// Capacity failure / spot interruption events.
	events, err := s.core.CoreV1().Events(ns).List(ctx, metav1.ListOptions{})
	if err == nil {
		for _, ev := range events.Items {
			ce := CapacityEvent{Pool: s.cfg.Pool, Kind: ev.InvolvedObject.Kind, Reason: ev.Reason, Message: ev.Message, At: ev.LastTimestamp.Time}
			if stockout, preempt := ClassifyEvent(ce); stockout || preempt {
				obs.CapacityEvents = append(obs.CapacityEvents, ce)
				if stockout {
					obs.StockoutEvents = append(obs.StockoutEvents, ev.Reason+": "+ev.Message)
				}
				if preempt {
					obs.PreemptionNotices++
				}
			}
		}
	}

	// Karpenter NodeClaim InsufficientCapacity status (dynamic, optional).
	nodeClaimGVR := schema.GroupVersionResource{Group: "karpenter.sh", Version: "v1", Resource: "nodeclaims"}
	if list, err := s.dyn.Resource(nodeClaimGVR).Namespace(ns).List(ctx, metav1.ListOptions{}); err == nil {
		for _, item := range list.Items {
			conds, _, _ := unstructured.NestedSlice(item.Object, "status", "conditions")
			for _, c := range conds {
				m, _ := c.(map[string]any)
				reason, _ := m["reason"].(string)
				msg, _ := m["message"].(string)
				ce := CapacityEvent{Pool: s.cfg.Pool, Kind: "NodeClaim", Reason: reason, Message: msg}
				if stockout, preempt := ClassifyEvent(ce); stockout || preempt {
					obs.CapacityEvents = append(obs.CapacityEvents, ce)
					if stockout {
						obs.StockoutEvents = append(obs.StockoutEvents, "NodeClaim "+reason+": "+msg)
					} else if preempt {
						obs.PreemptionNotices++
					}
				}
			}
		}
	}

	// Pod metrics -> per-workload average utilization.
	s.collectUtilization(ctx, &obs, pods, podByKey)

	// Ingress RTT probe from this cluster to the configured home endpoint.
	if s.cfg.HomePool != "" && s.cfg.HomeProbeURL != "" {
		client := &http.Client{Timeout: 2 * time.Second}
		start := time.Now()
		req, err := http.NewRequestWithContext(ctx, http.MethodHead, s.cfg.HomeProbeURL, nil)
		if err == nil {
			if resp, err := client.Do(req); err == nil {
				_ = resp.Body.Close()
				obs.MeasuredRTTFromHomeMs = map[string]float64{s.cfg.HomePool: float64(time.Since(start).Microseconds()) / 1000.0}
			}
		}
	}
	return obs, nil
}

func (s *KubeSource) collectUtilization(ctx context.Context, obs *Observation, pods *corev1.PodList, podByKey map[string]Pod) {
	podMetricsGVR := schema.GroupVersionResource{Group: "metrics.k8s.io", Version: "v1beta1", Resource: "pods"}
	list, err := s.dyn.Resource(podMetricsGVR).Namespace(s.cfg.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return
	}
	type acc struct {
		cpuSum, memSum float64
		n              int
	}
	byWorkload := map[string]*acc{}
	keyOf := func(labels map[string]string) string {
		t, p, svc := workloadIdentity(labels)
		return t + "/" + p + "/" + svc
	}
	for _, item := range list.Items {
		ns, _ := item.Object["metadata"].(map[string]any)["namespace"].(string)
		name, _ := item.Object["metadata"].(map[string]any)["name"].(string)
		po, ok := podByKey[ns+"/"+name]
		if !ok {
			continue
		}
		containers, _, _ := unstructured.NestedSlice(item.Object, "containers")
		var cpuMilli, memBytes float64
		for _, c := range containers {
			m, _ := c.(map[string]any)
			usage, _ := m["usage"].(map[string]any)
			if v, ok := usage["cpu"].(string); ok {
				if q, err := resource.ParseQuantity(v); err == nil {
					cpuMilli += float64(q.MilliValue())
				}
			}
			if v, ok := usage["memory"].(string); ok {
				if q, err := resource.ParseQuantity(v); err == nil {
					memBytes += float64(q.Value())
				}
			}
		}
		wk := keyOf(po.Labels)
		a := byWorkload[wk]
		if a == nil {
			a = &acc{}
			byWorkload[wk] = a
		}
		if po.RequestsCPU > 0 {
			a.cpuSum += cpuMilli / float64(po.RequestsCPU)
		}
		if po.RequestsMem > 0 {
			a.memSum += memBytes / float64(po.RequestsMem)
		}
		a.n++
	}
	if obs.Metrics == nil {
		obs.Metrics = map[string]WorkloadMetrics{}
	}
	for wk, a := range byWorkload {
		if a.n == 0 {
			continue
		}
		m := obs.Metrics[wk]
		m.AvgCPU = a.cpuSum / float64(a.n)
		m.AvgMem = a.memSum / float64(a.n)
		obs.Metrics[wk] = m
	}
}

// KubeScaler scales Deployments through the scale subresource.
type KubeScaler struct {
	core kubernetes.Interface
}

func NewKubeScaler(core kubernetes.Interface) *KubeScaler { return &KubeScaler{core: core} }

func (s *KubeScaler) Scale(ctx context.Context, namespace, deployment string, replicas int) error {
	if replicas < 0 {
		return fmt.Errorf("negative replicas %d", replicas)
	}
	scale, err := s.core.AppsV1().Deployments(namespace).GetScale(ctx, deployment, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if int(scale.Spec.Replicas) == replicas {
		return nil
	}
	scale.Spec.Replicas = int32(replicas)
	_, err = s.core.AppsV1().Deployments(namespace).UpdateScale(ctx, deployment, scale, metav1.UpdateOptions{})
	return err
}

var _ = resource.ParseQuantity
