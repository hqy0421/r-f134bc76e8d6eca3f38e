package projection

import (
	"context"

	"servicefederator/internal/store"
)

type Reader struct{ store *store.Store }

func New(database *store.Store) *Reader { return &Reader{store: database} }
func (r *Reader) Get(ctx context.Context, namespace, name string) (store.Import, error) {
	return r.store.Import(ctx, store.ServiceKey{Namespace: namespace, Name: name})
}
func (r *Reader) List(ctx context.Context) ([]store.Import, error) { return r.store.ListImports(ctx) }
func (r *Reader) Receipts(ctx context.Context, limit int) ([]store.Receipt, error) {
	return r.store.Receipts(ctx, limit)
}

// Readiness is the consumer-side dependency gate. It composes the projected
// import, its own probe result and every transitively required dependency.
func (r *Reader) Readiness(ctx context.Context, namespace, name string) (store.Readiness, error) {
	return r.store.Readiness(ctx, store.ServiceKey{Namespace: namespace, Name: name})
}
func (r *Reader) ListReadiness(ctx context.Context) ([]store.Readiness, error) {
	return r.store.ListReadiness(ctx)
}
func (r *Reader) SetDependencies(ctx context.Context, namespace, name string, dependencies []store.ServiceKey) ([]store.ServiceKey, error) {
	return r.store.ReplaceDependencies(ctx, store.ServiceKey{Namespace: namespace, Name: name}, dependencies)
}
func (r *Reader) Dependencies(ctx context.Context, namespace, name string) ([]store.ServiceKey, error) {
	return r.store.Dependencies(ctx, store.ServiceKey{Namespace: namespace, Name: name})
}
func (r *Reader) ClearDependencies(ctx context.Context, namespace, name string) error {
	return r.store.ClearDependencies(ctx, store.ServiceKey{Namespace: namespace, Name: name})
}
