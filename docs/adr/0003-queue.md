# Queue work in PostgreSQL

A separate broker would require synchronising approval and scheduling across stores. Transactional claims, leases and heartbeats keep queue state durable in PostgreSQL. Spark submission still requires reconciliation after an ambiguous failure.
