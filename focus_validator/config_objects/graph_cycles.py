"""Cycle detection for rule dependency graphs.

Graphs map each node to the nodes it points at. Nodes missing as keys are
treated as having no outgoing edges.
"""

from typing import Dict, Iterable, List, Mapping, Optional, Set


def strongly_connected_components(
    graph: Mapping[str, Iterable[str]],
) -> List[List[str]]:
    """Return the strongly connected components of graph (Tarjan's algorithm)."""
    index = 0
    stack: List[str] = []
    onstack: Set[str] = set()
    indices: Dict[str, int] = {}
    lowlink: Dict[str, int] = {}
    sccs: List[List[str]] = []

    def strongconnect(v: str) -> None:
        nonlocal index
        indices[v] = index
        lowlink[v] = index
        index += 1
        stack.append(v)
        onstack.add(v)
        for w in graph.get(v, ()):
            if w not in indices:
                strongconnect(w)
                lowlink[v] = min(lowlink[v], lowlink[w])
            elif w in onstack:
                lowlink[v] = min(lowlink[v], indices[w])
        if lowlink[v] == indices[v]:
            comp: List[str] = []
            while True:
                w = stack.pop()
                onstack.discard(w)
                comp.append(w)
                if w == v:
                    break
            sccs.append(comp)

    for v in list(graph.keys()):
        if v not in indices:
            strongconnect(v)
    return sccs


def find_simple_cycle(
    graph: Mapping[str, Iterable[str]], nodes: List[str]
) -> Optional[List[str]]:
    """Return one simple cycle within the subgraph induced by nodes, if any.

    The cycle is returned as a closed path: [a, b, ..., a].
    """
    target = set(nodes)
    visited: Set[str] = set()
    stack: List[str] = []
    onpath: Set[str] = set()

    def dfs(u: str) -> Optional[List[str]]:
        visited.add(u)
        stack.append(u)
        onpath.add(u)
        for v in graph.get(u, ()):
            if v not in target:
                continue
            if v not in visited:
                cyc = dfs(v)
                if cyc:
                    return cyc
            elif v in onpath:
                # reconstruct cycle v -> ... -> u -> v
                idx = len(stack) - 1
                while idx >= 0 and stack[idx] != v:
                    idx -= 1
                if idx >= 0:
                    return stack[idx:] + [v]
        onpath.remove(u)
        stack.pop()
        return None

    for n in nodes:
        if n not in visited:
            cyc = dfs(n)
            if cyc:
                return cyc
    return None
