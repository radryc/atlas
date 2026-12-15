package domain

import (
	"fmt"
	"os"

	"gopkg.in/yaml.v3"
)

// DecodeYAML decodes YAML or JSON (YAML is a superset of JSON) into out.
func DecodeYAML(data []byte, out any) error {
	if err := yaml.Unmarshal(data, out); err != nil {
		return fmt.Errorf("decode yaml: %w", err)
	}
	return nil
}

func DecodeYAMLFile(path string, out any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	return DecodeYAML(data, out)
}

func ParseCapacityPool(data []byte) (CapacityPool, error) {
	var p CapacityPool
	if err := DecodeYAML(data, &p); err != nil {
		return p, err
	}
	return p, p.Validate()
}

func ParseCapacityPoolSet(data []byte) (CapacityPoolSet, error) {
	var s CapacityPoolSet
	if err := DecodeYAML(data, &s); err != nil {
		return s, err
	}
	return s, s.Validate()
}

func ParsePoolRate(data []byte) (PoolRate, error) {
	var r PoolRate
	if err := DecodeYAML(data, &r); err != nil {
		return r, err
	}
	return r, r.Validate()
}

func ParseCommitment(data []byte) (Commitment, error) {
	var c Commitment
	if err := DecodeYAML(data, &c); err != nil {
		return c, err
	}
	return c, c.Validate()
}

func ParseWorkloadCapacity(data []byte) (WorkloadCapacity, error) {
	var w WorkloadCapacity
	if err := DecodeYAML(data, &w); err != nil {
		return w, err
	}
	return w, w.Normalized().Validate()
}

func ParseSupplySnapshot(data []byte) (SupplySnapshot, error) {
	var s SupplySnapshot
	if err := DecodeYAML(data, &s); err != nil {
		return s, err
	}
	return s, s.Validate()
}

func ParsePlacementPlan(data []byte) (PlacementPlan, error) {
	var p PlacementPlan
	if err := DecodeYAML(data, &p); err != nil {
		return p, err
	}
	return p, p.Validate()
}

func ParseVirtualKey(data []byte) (VirtualKey, error) {
	var k VirtualKey
	if err := DecodeYAML(data, &k); err != nil {
		return k, err
	}
	return k, k.Validate()
}

func MustYAML(v any) []byte {
	data, err := yaml.Marshal(v)
	if err != nil {
		panic(err)
	}
	return data
}
