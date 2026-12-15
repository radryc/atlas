// Package gateway implements Atlas's L7 API/LLM capacity gateway: virtual keys,
// sliding-window RPM/TPM/concurrency limits, USD budgets, provider adapters,
// SSE token accounting, and pre-flush 429/5xx failover.
package gateway

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/radryc/atlas/internal/domain"
	"github.com/radryc/atlas/internal/store"
)

var ErrKeyNotFound = errors.New("gateway: virtual key not found")

func HashKey(raw string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(raw)))
	return hex.EncodeToString(sum[:])
}

func NewRawKey() (string, error) {
	buf := make([]byte, 24)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return "sk-strata-" + hex.EncodeToString(buf), nil
}

type KeyResolver interface {
	ResolveKey(ctx context.Context, raw string) (*domain.VirtualKey, error)
}

type StoreKeyResolver struct {
	Store store.Store
}

func (r StoreKeyResolver) ResolveKey(ctx context.Context, raw string) (*domain.VirtualKey, error) {
	if r.Store == nil {
		return nil, ErrKeyNotFound
	}
	hash := HashKey(raw)
	paths, err := r.Store.List(ctx, "keys/")
	if err != nil {
		return nil, err
	}
	for _, p := range paths {
		var key domain.VirtualKey
		if _, err := store.GetYAML(ctx, r.Store, p, &key); err != nil {
			continue
		}
		if subtle.ConstantTimeCompare([]byte(strings.ToLower(key.KeyHashSHA256)), []byte(hash)) == 1 {
			if !key.Enabled {
				return nil, fmt.Errorf("%w: key revoked/disabled", ErrKeyNotFound)
			}
			cp := key
			return &cp, nil
		}
	}
	return nil, ErrKeyNotFound
}

type StaticKeyResolver struct {
	Keys []domain.VirtualKey
}

func (r StaticKeyResolver) ResolveKey(_ context.Context, raw string) (*domain.VirtualKey, error) {
	hash := HashKey(raw)
	for _, key := range r.Keys {
		if subtle.ConstantTimeCompare([]byte(strings.ToLower(key.KeyHashSHA256)), []byte(hash)) == 1 {
			if !key.Enabled {
				return nil, fmt.Errorf("%w: key revoked/disabled", ErrKeyNotFound)
			}
			cp := key
			return &cp, nil
		}
	}
	return nil, ErrKeyNotFound
}
