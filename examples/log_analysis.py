"""The log-analysis pipeline from projects.md, as a runnable graph fixture.

read (file1..8) -> parse each -> count words each -> merge all counts ->
top 10 -> write report. Eight branches run in parallel, then they join at
merge. Node functions take one argument per dependency (the dependencies'
outputs) and return their own output, exactly the projects.md contract.
"""

from dagx.graph import Graph

FILES = [f"file{i}.log" for i in range(1, 9)]


def read(path):
    """Pretend to read one log file: returns its lines."""
    return [f"{path} GET /", f"{path} POST /api", f"{path} GET /"]


def parse(lines):
    """Extract the request path from each line."""
    return [line.split()[2] for line in lines]


def count_word(paths):
    """Count request paths in one file's parsed lines."""
    counts = {}
    for path in paths:
        counts[path] = counts.get(path, 0) + 1
    return counts


def merge(*counts):
    """Join eight per-file counts into one."""
    total = {}
    for c in counts:
        for key, value in c.items():
            total[key] = total.get(key, 0) + value
    return total


def top10(total):
    """The ten most requested paths."""
    return sorted(total.items(), key=lambda kv: (-kv[1], kv[0]))[:10]


def report(top):
    """Render the result as text (the pipeline's final output)."""
    return "\n".join(f"{key}: {value}" for key, value in top)


def build_graph() -> Graph:
    """Build the example pipeline: 8 branches, 27 nodes."""
    g = Graph()
    for i, path in enumerate(FILES, start=1):
        g.add(f"read{i}", (lambda p=path: lambda: read(p))())
        g.add(f"parse{i}", parse, dependsOn=[f"read{i}"])
        g.add(f"count{i}", count_word, dependsOn=[f"parse{i}"])
    g.add("merge", merge, dependsOn=[f"count{i}" for i in range(1, len(FILES) + 1)])
    g.add("top10", top10, dependsOn=["merge"])
    g.add("report", report, dependsOn=["top10"])
    return g
