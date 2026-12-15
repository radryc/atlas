package store

import (
	"context"
	"fmt"
	"path"
	"strings"

	"gopkg.in/yaml.v3"
)

func PoolPath(name string) string    { return path.Join("pools", name+".yaml") }
func PoolSetPath(name string) string { return path.Join("poolsets", name+".yaml") }
func RatePath(pool string) string    { return path.Join("rates", pool+".yaml") }
func CommitPath(name string) string  { return path.Join("commitments", name+".yaml") }
func WorkloadPath(tenant, partition, service string) string {
	return path.Join("workloads", tenant, partition, service+".yaml")
}
func PlanPath(tenant, partition, service string) string {
	return path.Join("plans", tenant, partition, service+".json")
}
func DecisionPath(tenant, partition, service, date string, epoch int64) string {
	return path.Join("decisions", tenant, partition, service, date, fmt.Sprintf("%d.json", epoch))
}
func KeyPath(tenant, keyID string) string { return path.Join("keys", tenant, keyID+".yaml") }
func DrainPath(pool string) string        { return path.Join("drains", pool+".yaml") }

const FreezePath = "freeze.yaml"

func EncodeYAML(v any) ([]byte, error) {
	return yaml.Marshal(v)
}

func DecodeYAML(data []byte, out any) error {
	return yaml.Unmarshal(data, out)
}

func PutYAML(ctx context.Context, s Store, p string, v any, expectedVersionID string, mc MutationContext) (VersionedObject, error) {
	data, err := EncodeYAML(v)
	if err != nil {
		return VersionedObject{}, err
	}
	return s.Put(ctx, p, data, expectedVersionID, mc)
}

func GetYAML(ctx context.Context, s Store, p string, out any) (VersionedObject, error) {
	obj, err := s.Get(ctx, p)
	if err != nil {
		return obj, err
	}
	if err := DecodeYAML(obj.Content, out); err != nil {
		return obj, fmt.Errorf("decode %s: %w", p, err)
	}
	return obj, nil
}

func WriteJSON(ctx context.Context, s Store, p string, content []byte, expectedVersionID string, mc MutationContext) (VersionedObject, error) {
	return s.Put(ctx, p, content, expectedVersionID, mc)
}

// LoadContextAnnotations are optional labels used by CLI callers when they
// inspect stored objects; kept here to avoid importing CLI details into store.
func KindFromPath(p string) string {
	trimmed := strings.TrimPrefix(p, "/atlas/v1/")
	if i := strings.Index(trimmed, "/"); i >= 0 {
		return trimmed[:i]
	}
	return trimmed
}

var _ Store = (*FSStore)(nil)
