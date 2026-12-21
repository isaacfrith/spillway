# Share one control plane

Independent CLI and agent implementations could enforce different rules. A FastAPI modular monolith keeps validation common across clients, at the cost of requiring a running service for experiment operations. The worker runs separately so API restarts leave scheduling independent.
