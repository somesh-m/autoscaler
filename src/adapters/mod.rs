pub mod clickhouse;

// CockroachDB and Dragonfly adapters will implement ScalingAdapter here. Their
// scaling units and operation state machines should not leak into the controller.
