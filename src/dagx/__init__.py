"""dagx: DAG Task Executor.

A graph of nodes runs on a fixed pool of worker threads. A node starts when
all its dependencies succeeded, runs exactly once, and its output flows to
its consumers. The engine is the course project core; the product layer
(CLI, YAML, dashboard) lives in dagx.product.
"""

__version__ = "0.1.0"
