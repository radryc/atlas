package optimizer

import (
	"testing"

	"github.com/radryc/atlas/internal/domain"
)

func TestVersionGatingStrictAndAllowPrevious(t *testing.T) {
	makeScenario := func() *Scenario {
		now := testNow()
		sc := &Scenario{
			Workload: baseWorkload(),
			PoolSet: domain.CapacityPoolSet{
				APIVersion: domain.APIVersionV1Alpha1, Kind: "CapacityPoolSet",
				Metadata: domain.ObjectMeta{Name: "prod-eu"},
				Spec: domain.CapacityPoolSetSpec{Tenant: "acme", Pools: []string{"aws-reserved", "gcp-spot"},
					PoolPriority: []domain.MarketTier{domain.TierReserved, domain.TierSpot}},
			},
			Pools: []domain.CapacityPool{
				k8sPool("aws-reserved", "aws", "eu-west-1", domain.TierReserved),
				k8sPool("gcp-spot", "gcp", "europe-west1", domain.TierSpot),
			},
			Rates: []domain.PoolRate{
				rateFor("aws-reserved", 0.05, 0.005, nil, now),
				rateFor("gcp-spot", 0.01, 0.002, nil, now),
			},
			Supply: []domain.SupplySnapshot{
				supplyFor("aws-reserved", 2000, 1000, 5*(1<<30), 1<<30, 1, 0, now),
				supplyFor("gcp-spot", 100000, 3000, 100*(1<<30), 3*(1<<30), 3, 0, now),
			},
			ExpectedRelease: "v2",
			PreviousRelease: "v1",
			DesiredReplicas: 5,
			Now:             now,
		}
		// Spill pool still on previous release.
		sc.Supply[1].Workloads[0].ObservedReleases = []string{"v1"}
		return sc
	}

	// Strict rejects stale spill pool.
	sc := makeScenario()
	in, err := sc.ToInput()
	if err != nil {
		t.Fatal(err)
	}
	plan, err := Optimize(in)
	if err != nil {
		t.Fatal(err)
	}
	spill, _ := candidate(plan, "gcp-spot")
	if spill.Accepted || spill.RejectionReason != domain.RejectVersionSkew {
		t.Fatalf("strict policy should reject stale spill pool: %+v", spill)
	}
	if allocationTarget(plan, "gcp-spot") != 0 {
		t.Fatalf("stale spill pool received replicas")
	}

	// allow-previous accepts v1 while rollout is in flight.
	sc.Workload.Spec.VersionSkewPolicy = "allow-previous"
	in, _ = sc.ToInput()
	plan, err = Optimize(in)
	if err != nil {
		t.Fatal(err)
	}
	spill, _ = candidate(plan, "gcp-spot")
	if !spill.Accepted || allocationTarget(plan, "gcp-spot") != 3 {
		t.Fatalf("allow-previous should accept previous release: %+v alloc=%d", spill, allocationTarget(plan, "gcp-spot"))
	}

	// OUT_OF_SYNC always rejects with VERSION_SKEW even if release matches.
	sc = makeScenario()
	sc.OutOfSyncPools = []string{"gcp-spot"}
	sc.Supply[1].Workloads[0].ObservedReleases = []string{"v2"}
	in, _ = sc.ToInput()
	plan, err = Optimize(in)
	if err != nil {
		t.Fatal(err)
	}
	spill, _ = candidate(plan, "gcp-spot")
	if spill.Accepted || spill.RejectionReason != domain.RejectVersionSkew || spill.RejectionDetail == "" {
		t.Fatalf("OUT_OF_SYNC should reject VERSION_SKEW: %+v", spill)
	}

	// A zero-replica spill pool with no observed pods is allowed for pre-scaling.
	sc = makeScenario()
	sc.Supply[1].Workloads[0] = domain.WorkloadSupply{
		Tenant: "acme", Partition: "prod", Service: "checkout", DesiredReplicas: 5,
		ReadyReplicas: 0, PendingReplicas: 0,
	}
	in, _ = sc.ToInput()
	plan, err = Optimize(in)
	if err != nil {
		t.Fatal(err)
	}
	spill, _ = candidate(plan, "gcp-spot")
	if !spill.Accepted {
		t.Fatalf("zero-replica pool should be allowed for pre-scaling: %+v", spill)
	}
	if allocationTarget(plan, "gcp-spot") != 3 {
		t.Fatalf("zero-replica spill target = %d, want 3", allocationTarget(plan, "gcp-spot"))
	}
}
