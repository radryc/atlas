// Command atlasctl is the Atlas operator CLI. Phase 0 supports offline
// simulation against mock snapshots plus local MonoFS-layout store operations.
package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/radryc/atlas/internal/domain"
	"github.com/radryc/atlas/internal/optimizer"
	"github.com/radryc/atlas/internal/store"
	"gopkg.in/yaml.v3"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		printUsage(stdout)
		if len(args) == 0 {
			return 2
		}
		return 0
	}
	var err error
	switch args[0] {
	case "pools":
		err = cmdPools(args[1:], stdout)
	case "plan":
		err = cmdPlan(args[1:], stdout)
	case "explain":
		err = cmdExplain(args[1:], stdout)
	case "simulate":
		err = cmdSimulate(args[1:], stdout)
	case "drain":
		err = cmdDrain(args[1:], stdout)
	case "restore":
		err = cmdRestore(args[1:], stdout)
	case "freeze":
		err = cmdFreeze(args[1:], stdout)
	case "unfreeze":
		err = cmdUnfreeze(args[1:], stdout)
	case "keys":
		err = cmdKeys(args[1:], stdout)
	default:
		err = fmt.Errorf("unknown command %q", args[0])
	}
	if err != nil {
		fmt.Fprintln(stderr, "atlasctl:", err)
		return 1
	}
	return 0
}

func printUsage(w io.Writer) {
	fmt.Fprint(w, `atlasctl — Atlas capacity management operator CLI

Usage:
  atlasctl pools list [--store DIR] [--format text|json]
  atlasctl pools describe <pool> [--store DIR] [--format text|json]
  atlasctl plan get <partition>/<service> [--tenant T] [--plan FILE] [--cache FILE] [--store DIR]
  atlasctl explain <partition>/<service> [--tenant T] [--epoch N] [--plan FILE] [--cache FILE] [--store DIR]
  atlasctl simulate --snapshot FILE [--replicas N] [--fail-pool POOL]... [--format text|json]
  atlasctl drain <pool> --reason REASON [--ttl 2h] [--store DIR]
  atlasctl restore <pool> [--store DIR]
  atlasctl freeze [--partition P]... --reason REASON [--store DIR]
  atlasctl unfreeze [--partition P]... [--store DIR]
  atlasctl keys create --tenant T --partition P [--poolset SET]... [--model M]... [--rpm N] [--tpm N]
  atlasctl keys list [--tenant T] [--store DIR] [--format text|json]
  atlasctl keys revoke <keyID> [--tenant T] [--store DIR]
`)
}

// parseFlexible parses flags placed before or after positional arguments.
func parseFlexible(fs *flag.FlagSet, args []string) ([]string, error) {
	var flagArgs, positional []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			positional = append(positional, args[i+1:]...)
			break
		}
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			positional = append(positional, arg)
			continue
		}
		name := strings.TrimLeft(arg, "-")
		hasValue := false
		if idx := strings.Index(name, "="); idx >= 0 {
			name = name[:idx]
			hasValue = true
		}
		f := fs.Lookup(name)
		if f == nil {
			return nil, fmt.Errorf("flag provided but not defined: -%s", name)
		}
		if hasValue {
			flagArgs = append(flagArgs, arg)
			continue
		}
		if bf, ok := f.Value.(interface{ IsBoolFlag() bool }); ok && bf.IsBoolFlag() {
			flagArgs = append(flagArgs, arg)
			continue
		}
		if i+1 >= len(args) {
			return nil, fmt.Errorf("flag needs an argument: -%s", name)
		}
		flagArgs = append(flagArgs, arg, args[i+1])
		i++
	}
	if err := fs.Parse(flagArgs); err != nil {
		return nil, err
	}
	return positional, nil
}

type stringList []string

func (s *stringList) String() string { return strings.Join(*s, ",") }
func (s *stringList) Set(v string) error {
	*s = append(*s, v)
	return nil
}

func defaultStoreRoot() string {
	if v := strings.TrimSpace(os.Getenv("ATLAS_STORE_DIR")); v != "" {
		return v
	}
	return store.DefaultRoot
}

func defaultCachePath() string {
	if v := strings.TrimSpace(os.Getenv("ATLAS_PLAN_CACHE")); v != "" {
		return v
	}
	return store.DefaultPlanCachePath
}

func mutationCtx(by, reason string) store.MutationContext {
	return store.MutationContext{
		PrincipalID:   by,
		Reason:        reason,
		CorrelationID: fmt.Sprintf("atlasctl-%d", time.Now().UTC().UnixNano()),
	}
}

func readResource(path string, out any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err := yaml.Unmarshal(data, out); err != nil {
		return err
	}
	return nil
}

func cmdPools(args []string, stdout io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: atlasctl pools list|describe ...")
	}
	sub := args[0]
	fs := flag.NewFlagSet("pools "+sub, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	storeDir := fs.String("store", defaultStoreRoot(), "Atlas store root")
	format := fs.String("format", "text", "Output format: text or json")
	pos, err := parseFlexible(fs, args[1:])
	if err != nil {
		return err
	}
	ctx := context.Background()
	fsStore, closeStore, err := store.OpenFromEnv(*storeDir)
	if err != nil {
		return err
	}
	defer closeStore()
	switch sub {
	case "list":
		paths, err := fsStore.List(ctx, "pools/")
		if err != nil {
			return err
		}
		var pools []domain.CapacityPool
		for _, p := range paths {
			var pool domain.CapacityPool
			if _, err := store.GetYAML(ctx, fsStore, p, &pool); err != nil {
				return err
			}
			pools = append(pools, pool)
		}
		if *format == "json" {
			return writeJSON(stdout, pools)
		}
		tw := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "NAME\tKIND\tCLOUD\tREGION\tTIER\tENABLED")
		for _, p := range pools {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%t\n", p.Metadata.Name, p.Spec.Kind, p.Spec.Cloud, p.Spec.Region, p.Spec.MarketTier, p.Spec.Enabled)
		}
		return tw.Flush()
	case "describe":
		if len(pos) != 1 {
			return errors.New("usage: atlasctl pools describe <pool>")
		}
		var pool domain.CapacityPool
		if _, err := store.GetYAML(ctx, fsStore, store.PoolPath(pos[0]), &pool); err != nil {
			return err
		}
		if *format == "json" {
			return writeJSON(stdout, pool)
		}
		data, err := yaml.Marshal(pool)
		if err != nil {
			return err
		}
		_, err = stdout.Write(data)
		return err
	default:
		return fmt.Errorf("unknown pools subcommand %q", sub)
	}
}

func parseWorkloadArg(pos []string, tenant string) (string, string, string, error) {
	if len(pos) != 1 {
		return "", "", "", errors.New("expected <partition>/<service> or <tenant>/<partition>/<service>")
	}
	parts := strings.Split(pos[0], "/")
	switch len(parts) {
	case 2:
		if strings.TrimSpace(parts[0]) == "" || strings.TrimSpace(parts[1]) == "" {
			return "", "", "", fmt.Errorf("invalid workload key %q", pos[0])
		}
		return tenant, parts[0], parts[1], nil
	case 3:
		if strings.TrimSpace(parts[0]) == "" || strings.TrimSpace(parts[1]) == "" || strings.TrimSpace(parts[2]) == "" {
			return "", "", "", fmt.Errorf("invalid workload key %q", pos[0])
		}
		return parts[0], parts[1], parts[2], nil
	default:
		return "", "", "", fmt.Errorf("invalid workload key %q", pos[0])
	}
}

type planLoadOptions struct {
	tenant    string
	partition string
	service   string
	store     string
	cache     string
	plan      string
	epoch     int64
}

func loadPlan(opts planLoadOptions) (*domain.PlacementPlan, error) {
	if opts.plan != "" {
		var plan domain.PlacementPlan
		if err := readResource(opts.plan, &plan); err != nil {
			return nil, fmt.Errorf("read plan %s: %w", opts.plan, err)
		}
		if err := plan.Validate(); err != nil {
			return nil, err
		}
		return &plan, nil
	}
	ctx := context.Background()
	fsStore, closeStore, err := store.OpenFromEnv(opts.store)
	if err != nil {
		return nil, err
	}
	defer closeStore()
	// If we have a full lookup key from the caller, try store first.
	if opts.partition != "" && opts.service != "" {
		planPath := store.PlanPath(opts.tenant, opts.partition, opts.service)
		if obj, err := fsStore.Get(ctx, planPath); err == nil {
			var plan domain.PlacementPlan
			if err := domain.DecodeYAML(obj.Content, &plan); err != nil {
				return nil, err
			}
			if opts.epoch == 0 || plan.Epoch == opts.epoch {
				if err := plan.Validate(); err != nil {
					return nil, err
				}
				return &plan, nil
			}
			// Look in the decision archive for a specific epoch.
			decision, derr := loadDecisionByEpoch(ctx, fsStore, opts.tenant, opts.partition, opts.service, opts.epoch)
			if derr == nil {
				return decision, nil
			}
		}
	}
	cache := store.NewPlanCache(opts.cache)
	plan, err := cache.Load()
	if err != nil {
		return nil, err
	}
	return plan, nil
}

func loadDecisionByEpoch(ctx context.Context, s store.Store, tenant, partition, service string, epoch int64) (*domain.PlacementPlan, error) {
	prefix := filepath.ToSlash(filepath.Join("decisions", tenant, partition, service))
	paths, err := s.List(ctx, prefix)
	if err != nil {
		return nil, err
	}
	for _, p := range paths {
		if filepath.Base(p) != fmt.Sprintf("%d.json", epoch) {
			continue
		}
		obj, err := s.Get(ctx, p)
		if err != nil {
			return nil, err
		}
		var trace domain.DecisionTrace
		if err := json.Unmarshal(obj.Content, &trace); err != nil {
			return nil, err
		}
		plan := &domain.PlacementPlan{
			Epoch:       trace.Epoch,
			GeneratedAt: trace.Timestamp,
			Trace:       trace,
		}
		// Decision trace archives may not carry allocations; validate only
		// what we can and let explain render the trace.
		return plan, nil
	}
	return nil, store.ErrNotFound
}

func cmdPlan(args []string, stdout io.Writer) error {
	if len(args) == 0 || args[0] != "get" {
		return errors.New("usage: atlasctl plan get <partition>/<service>")
	}
	fs := flag.NewFlagSet("plan get", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	tenant := fs.String("tenant", "default", "Tenant")
	storeDir := fs.String("store", defaultStoreRoot(), "Atlas store root")
	cachePath := fs.String("cache", defaultCachePath(), "Local fail-static plan cache")
	planFile := fs.String("plan", "", "Read a placement plan JSON/YAML file")
	format := fs.String("format", "text", "Output format: text or json")
	pos, err := parseFlexible(fs, args[1:])
	if err != nil {
		return err
	}
	t, p, s, err := parseWorkloadArg(pos, *tenant)
	if err != nil {
		return err
	}
	plan, err := loadPlan(planLoadOptions{
		tenant: t, partition: p, service: s, store: *storeDir, cache: *cachePath, plan: *planFile,
	})
	if err != nil {
		return err
	}
	if *format == "json" {
		return writeJSON(stdout, plan)
	}
	fmt.Fprintf(stdout, "Workload: %s\nEpoch: %d\nState: %s\nGenerated: %s\nEstimated: $%.4f/hr\n\n",
		plan.WorkloadKey, plan.Epoch, plan.State, plan.GeneratedAt.Format(time.RFC3339), plan.EstimatedHourlyUSD())
	tw := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "POOL\tTARGET\tWEIGHT\tSTATE\tEST_USD_HR")
	for _, a := range plan.Allocations {
		fmt.Fprintf(tw, "%s\t%d\t%d\t%s\t%.4f\n", a.Pool, a.TargetReplicas, a.TrafficWeight, a.State, a.EstHourlyUSD)
	}
	return tw.Flush()
}

func cmdExplain(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("explain", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	tenant := fs.String("tenant", "default", "Tenant")
	storeDir := fs.String("store", defaultStoreRoot(), "Atlas store root")
	cachePath := fs.String("cache", defaultCachePath(), "Local fail-static plan cache")
	planFile := fs.String("plan", "", "Read a placement plan JSON/YAML file")
	epoch := fs.Int64("epoch", 0, "Epoch to explain")
	format := fs.String("format", "text", "Output format: text or json")
	pos, err := parseFlexible(fs, args)
	if err != nil {
		return err
	}
	t, p, s, err := parseWorkloadArg(pos, *tenant)
	if err != nil {
		return err
	}
	plan, err := loadPlan(planLoadOptions{
		tenant: t, partition: p, service: s, store: *storeDir, cache: *cachePath, plan: *planFile, epoch: *epoch,
	})
	if err != nil {
		return err
	}
	if *format == "json" {
		return writeJSON(stdout, plan)
	}
	renderExplain(stdout, plan)
	return nil
}

func renderExplain(w io.Writer, plan *domain.PlacementPlan) {
	fmt.Fprintf(w, "DecisionTrace epoch=%d trigger=%s workload=%s\n",
		plan.Trace.Epoch, plan.Trace.Trigger, plan.WorkloadKey)
	fmt.Fprintf(w, "Expected release: %s\nEstimated spend: $%.4f/hr\nPlan state: %s\nSummary: %s\n\n",
		plan.Trace.ExpectedRelease, plan.Trace.EstimatedSpendUSD, plan.State, plan.Trace.Summary)
	fmt.Fprintln(w, "Allocations:")
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "  POOL\tTARGET\tWEIGHT\tSTATE\tEST_USD_HR")
	for _, a := range plan.Allocations {
		fmt.Fprintf(tw, "  %s\t%d\t%d\t%s\t%.4f\n", a.Pool, a.TargetReplicas, a.TrafficWeight, a.State, a.EstHourlyUSD)
	}
	_ = tw.Flush()
	fmt.Fprintln(w, "\nCandidates:")
	tw = tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "  POOL\tACCEPTED\tCOMPUTE\tEGRESS\tRTT\tCOLD\tCOMMIT\tTOTAL\tREJECTION")
	for _, c := range plan.Trace.Candidates {
		reason := string(c.RejectionReason)
		if c.RejectionDetail != "" {
			reason = strings.TrimSpace(reason + " " + c.RejectionDetail)
		}
		if reason == "" {
			reason = "-"
		}
		fmt.Fprintf(tw, "  %s\t%t\t%.4f\t%.4f\t%.4f\t%.4f\t%.4f\t%.4f\t%s\n",
			c.Pool, c.Accepted, c.ComputeCostUSD, c.EgressCostUSD, c.RTTPenalty,
			c.ColdStartPenalty, c.CommitmentBonus, c.TotalScore, reason)
	}
	_ = tw.Flush()
}

func cmdSimulate(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("simulate", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	snapshot := fs.String("snapshot", "", "Scenario YAML/JSON snapshot file")
	tenant := fs.String("tenant", "", "Override workload tenant")
	partition := fs.String("partition", "", "Override workload partition")
	service := fs.String("service", "", "Override workload service")
	replicas := fs.Int("replicas", 0, "Override desired replica count")
	format := fs.String("format", "text", "Output format: text or json")
	jsonOut := fs.Bool("json", false, "Shorthand for --format json")
	var failPools stringList
	fs.Var(&failPools, "fail-pool", "Simulate a pool failure (repeatable)")
	pos, err := parseFlexible(fs, args)
	if err != nil {
		return err
	}
	if *snapshot == "" {
		if len(pos) == 1 {
			*snapshot = pos[0]
		} else {
			return errors.New("--snapshot is required")
		}
	}
	sc, err := optimizer.LoadScenario(*snapshot)
	if err != nil {
		return err
	}
	if *tenant != "" {
		sc.Workload.Spec.Tenant = *tenant
	}
	if *partition != "" {
		sc.Workload.Spec.Partition = *partition
	}
	if *service != "" {
		sc.Workload.Spec.Service = *service
	}
	if *replicas > 0 {
		sc.DesiredReplicas = *replicas
	}
	if sc.PoolStates == nil {
		sc.PoolStates = map[string]domain.PoolHealthState{}
	}
	for _, pool := range failPools {
		sc.PoolStates[pool] = domain.PoolUnreachable
	}
	if err := sc.Validate(); err != nil {
		return err
	}
	in, err := sc.ToInput()
	if err != nil {
		return err
	}
	plan, err := optimizer.Optimize(in)
	if err != nil {
		return err
	}
	if *format == "json" || *jsonOut {
		return writeJSON(stdout, plan)
	}
	renderExplain(stdout, &plan)
	return nil
}

func cmdDrain(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("drain", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	storeDir := fs.String("store", defaultStoreRoot(), "Atlas store root")
	reason := fs.String("reason", "", "Reason for drain (required)")
	ttl := fs.String("ttl", "", "Optional drain TTL (e.g. 2h)")
	by := fs.String("by", "atlasctl", "Principal ID for audit")
	pos, err := parseFlexible(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 || *reason == "" {
		return errors.New("usage: atlasctl drain <pool> --reason REASON [--ttl 2h]")
	}
	now := time.Now().UTC()
	rec := domain.DrainRecord{Pool: pos[0], Reason: *reason, TTL: *ttl, CreatedAt: now, CreatedBy: *by}
	if *ttl != "" {
		d, err := time.ParseDuration(*ttl)
		if err != nil {
			return fmt.Errorf("parse --ttl: %w", err)
		}
		rec.ExpiresAt = now.Add(d)
	}
	if err := rec.Validate(); err != nil {
		return err
	}
	ctx := context.Background()
	fsStore, closeStore, err := store.OpenFromEnv(*storeDir)
	if err != nil {
		return err
	}
	defer closeStore()
	expected := ""
	obj, err := fsStore.Get(ctx, store.DrainPath(pos[0]))
	if err == nil {
		expected = obj.VersionID
	} else if !errors.Is(err, store.ErrNotFound) {
		return err
	}
	_, err = store.PutYAML(ctx, fsStore, store.DrainPath(pos[0]), rec, expected, mutationCtx(*by, *reason))
	if err != nil {
		return err
	}
	fmt.Fprintf(stdout, "pool %s drained (%s)\n", pos[0], *reason)
	return nil
}

func cmdRestore(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("restore", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	storeDir := fs.String("store", defaultStoreRoot(), "Atlas store root")
	by := fs.String("by", "atlasctl", "Principal ID for audit")
	reason := fs.String("reason", "operator restore", "Reason for audit")
	pos, err := parseFlexible(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return errors.New("usage: atlasctl restore <pool>")
	}
	ctx := context.Background()
	fsStore, closeStore, err := store.OpenFromEnv(*storeDir)
	if err != nil {
		return err
	}
	defer closeStore()
	obj, err := fsStore.Get(ctx, store.DrainPath(pos[0]))
	if err != nil {
		return err
	}
	if err := fsStore.Delete(ctx, store.DrainPath(pos[0]), obj.VersionID, mutationCtx(*by, *reason)); err != nil {
		return err
	}
	fmt.Fprintf(stdout, "pool %s restored\n", pos[0])
	return nil
}

func loadFreeze(ctx context.Context, s store.Store) (domain.FreezeState, string, error) {
	var state domain.FreezeState
	obj, err := store.GetYAML(ctx, s, store.FreezePath, &state)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return domain.FreezeState{}, "", nil
		}
		return state, "", err
	}
	return state, obj.VersionID, nil
}

func cmdFreeze(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("freeze", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	storeDir := fs.String("store", defaultStoreRoot(), "Atlas store root")
	reason := fs.String("reason", "", "Reason for freeze (required)")
	by := fs.String("by", "atlasctl", "Principal ID for audit")
	var partitions stringList
	fs.Var(&partitions, "partition", "Partition to freeze (repeatable; omission freezes globally)")
	pos, err := parseFlexible(fs, args)
	if err != nil {
		return err
	}
	if len(pos) > 0 {
		return errors.New("usage: atlasctl freeze [--partition P]... --reason REASON")
	}
	if *reason == "" {
		return errors.New("--reason is required")
	}
	ctx := context.Background()
	fsStore, closeStore, err := store.OpenFromEnv(*storeDir)
	if err != nil {
		return err
	}
	defer closeStore()
	state, expected, err := loadFreeze(ctx, fsStore)
	if err != nil {
		return err
	}
	state.Reason = *reason
	state.CreatedAt = time.Now().UTC()
	state.CreatedBy = *by
	if len(partitions) == 0 {
		state.Global = true
	} else {
		state.Partitions = uniqueStrings(append(state.Partitions, partitions...))
	}
	if err := state.Validate(); err != nil {
		return err
	}
	if _, err := store.PutYAML(ctx, fsStore, store.FreezePath, state, expected, mutationCtx(*by, *reason)); err != nil {
		return err
	}
	if state.Global {
		fmt.Fprintln(stdout, "global capacity freeze active")
	} else {
		fmt.Fprintf(stdout, "capacity freeze active for partitions: %s\n", strings.Join(state.Partitions, ", "))
	}
	return nil
}

func cmdUnfreeze(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("unfreeze", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	storeDir := fs.String("store", defaultStoreRoot(), "Atlas store root")
	by := fs.String("by", "atlasctl", "Principal ID for audit")
	reason := fs.String("reason", "operator unfreeze", "Reason for audit")
	var partitions stringList
	fs.Var(&partitions, "partition", "Partition to unfreeze (repeatable)")
	pos, err := parseFlexible(fs, args)
	if err != nil {
		return err
	}
	if len(pos) > 0 {
		return errors.New("usage: atlasctl unfreeze [--partition P]...")
	}
	ctx := context.Background()
	fsStore, closeStore, err := store.OpenFromEnv(*storeDir)
	if err != nil {
		return err
	}
	defer closeStore()
	state, expected, err := loadFreeze(ctx, fsStore)
	if err != nil {
		return err
	}
	if expected == "" {
		fmt.Fprintln(stdout, "no freeze active")
		return nil
	}
	if len(partitions) == 0 {
		if err := fsStore.Delete(ctx, store.FreezePath, expected, mutationCtx(*by, *reason)); err != nil {
			return err
		}
		fmt.Fprintln(stdout, "capacity freeze cleared")
		return nil
	}
	remove := map[string]bool{}
	for _, p := range partitions {
		remove[p] = true
	}
	var kept []string
	for _, p := range state.Partitions {
		if !remove[p] {
			kept = append(kept, p)
		}
	}
	state.Partitions = kept
	if !state.Global && len(state.Partitions) == 0 {
		if err := fsStore.Delete(ctx, store.FreezePath, expected, mutationCtx(*by, *reason)); err != nil {
			return err
		}
		fmt.Fprintln(stdout, "capacity freeze cleared")
		return nil
	}
	if _, err := store.PutYAML(ctx, fsStore, store.FreezePath, state, expected, mutationCtx(*by, *reason)); err != nil {
		return err
	}
	fmt.Fprintf(stdout, "unfroze partitions; remaining freeze: global=%t partitions=%v\n", state.Global, state.Partitions)
	return nil
}

func cmdKeys(args []string, stdout io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: atlasctl keys create|list|revoke ...")
	}
	sub := args[0]
	fs := flag.NewFlagSet("keys "+sub, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	storeDir := fs.String("store", defaultStoreRoot(), "Atlas store root")
	tenant := fs.String("tenant", "default", "Tenant")
	partition := fs.String("partition", "default", "Partition")
	keyID := fs.String("key-id", "", "Key ID (default generated)")
	by := fs.String("by", "atlasctl", "Principal ID for audit")
	format := fs.String("format", "text", "Output format: text or json")
	allowedPoolSets := fs.String("allowed-poolsets", "", "Comma-separated allowed CapacityPoolSets")
	allowedModels := fs.String("allowed-models", "*", "Comma-separated allowed models")
	var poolSets stringList
	var models stringList
	fs.Var(&poolSets, "poolset", "Allowed CapacityPoolSet (repeatable)")
	fs.Var(&models, "model", "Allowed model (repeatable)")
	rpm := fs.Int64("rpm", 60, "RPM limit")
	tpm := fs.Int64("tpm", 0, "TPM limit")
	maxConc := fs.Int("max-concurrency", 0, "Max concurrent requests")
	daily := fs.Float64("daily-budget", 0, "Daily USD budget")
	monthly := fs.Float64("monthly-budget", 0, "Monthly USD budget")
	pos, err := parseFlexible(fs, args[1:])
	if err != nil {
		return err
	}
	ctx := context.Background()
	fsStore, closeStore, err := store.OpenFromEnv(*storeDir)
	if err != nil {
		return err
	}
	defer closeStore()
	switch sub {
	case "create":
		if *tenant == "" || *partition == "" {
			return errors.New("--tenant and --partition are required")
		}
		keyIDVal := *keyID
		if keyIDVal == "" {
			buf := make([]byte, 6)
			_, _ = rand.Read(buf)
			keyIDVal = "key-" + hex.EncodeToString(buf)
		}
		rawKey := make([]byte, 24)
		if _, err := rand.Read(rawKey); err != nil {
			return err
		}
		raw := "sk-strata-" + hex.EncodeToString(rawKey)
		sum := sha256.Sum256([]byte(raw))
		key := domain.VirtualKey{
			KeyID: keyIDVal, Tenant: *tenant, Partition: *partition,
			KeyHashSHA256: hex.EncodeToString(sum[:]),
			RPMLimit:      *rpm, TPMLimit: *tpm, MaxConcurrency: *maxConc,
			DailyBudgetUSD: *daily, MonthlyBudgetUSD: *monthly, Enabled: true,
		}
		if *allowedPoolSets != "" {
			key.AllowedPoolSets = append(key.AllowedPoolSets, splitCSV(*allowedPoolSets)...)
		}
		key.AllowedPoolSets = append(key.AllowedPoolSets, poolSets...)
		key.AllowedPoolSets = uniqueStrings(key.AllowedPoolSets)
		if len(key.AllowedPoolSets) == 0 {
			return errors.New("at least one --poolset or --allowed-poolsets is required")
		}
		if *allowedModels != "" {
			key.AllowedModels = append(key.AllowedModels, splitCSV(*allowedModels)...)
		}
		key.AllowedModels = append(key.AllowedModels, models...)
		key.AllowedModels = uniqueStrings(key.AllowedModels)
		if err := key.Validate(); err != nil {
			return err
		}
		path := store.KeyPath(key.Tenant, key.KeyID)
		expected := ""
		if obj, err := fsStore.Get(ctx, path); err == nil {
			expected = obj.VersionID
		} else if !errors.Is(err, store.ErrNotFound) {
			return err
		}
		if _, err := store.PutYAML(ctx, fsStore, path, key, expected, mutationCtx(*by, "create virtual key "+key.KeyID)); err != nil {
			return err
		}
		if *format == "json" {
			return writeJSON(stdout, map[string]any{"keyId": key.KeyID, "rawKey": raw, "virtualKey": key})
		}
		fmt.Fprintf(stdout, "keyId: %s\nrawKey: %s\n", key.KeyID, raw)
		return nil
	case "revoke":
		t := *tenant
		id := *keyID
		if len(pos) == 1 {
			parts := strings.Split(pos[0], "/")
			if len(parts) == 2 {
				t, id = parts[0], parts[1]
			} else {
				id = parts[0]
			}
		} else if len(pos) > 1 {
			return errors.New("usage: atlasctl keys revoke <keyID> [--tenant T]")
		}
		if id == "" {
			return errors.New("key ID is required")
		}
		path := store.KeyPath(t, id)
		obj, err := fsStore.Get(ctx, path)
		if err != nil {
			return err
		}
		if err := fsStore.Delete(ctx, path, obj.VersionID, mutationCtx(*by, "revoke virtual key "+id)); err != nil {
			return err
		}
		fmt.Fprintf(stdout, "revoked key %s/%s\n", t, id)
		return nil
	case "list":
		paths, err := fsStore.List(ctx, "keys/")
		if err != nil {
			return err
		}
		var keys []domain.VirtualKey
		for _, p := range paths {
			var k domain.VirtualKey
			if _, err := store.GetYAML(ctx, fsStore, p, &k); err != nil {
				return err
			}
			if *tenant != "" && k.Tenant != *tenant && *tenant != "default" {
				continue
			}
			keys = append(keys, k)
		}
		if *format == "json" {
			return writeJSON(stdout, keys)
		}
		for _, k := range keys {
			fmt.Fprintf(stdout, "%s/%s\tpartition=%s\tenabled=%t\trpm=%d\ttpm=%d\n", k.Tenant, k.KeyID, k.Partition, k.Enabled, k.RPMLimit, k.TPMLimit)
		}
		return nil
	default:
		return fmt.Errorf("unknown keys subcommand %q", sub)
	}
}

func splitCSV(raw string) []string {
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if v := strings.TrimSpace(part); v != "" {
			out = append(out, v)
		}
	}
	return out
}

func uniqueStrings(in []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range in {
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	return out
}

func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

var _ = yaml.Marshal
