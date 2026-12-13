from collections import Counter

import networkx as nx


def network(rows, limit=150, threshold=10):
    graph = nx.DiGraph()
    for r in rows:
        source, target = r["payer_vpa"], r["payee_vpa"]
        if graph.number_of_nodes() + len({source,target} - set(graph)) > limit:
            continue
        weight = graph.get_edge_data(source,target,{}).get("count",0)
        graph.add_edge(source,target,count=weight+1)
    names = sorted(graph)
    suspects = {n for n in names if max(graph.out_degree(n),graph.in_degree(n)) >= threshold}
    components = []
    for group in nx.weakly_connected_components(graph):
        if suspects.intersection(group):
            components.append({"accounts":sorted(group), "suspicious":sorted(suspects.intersection(group))})
    return {"nodes":[{"id":n,"fan_in":graph.in_degree(n),"fan_out":graph.out_degree(n),
                      "suspicious":n in suspects} for n in names],
            "edges":[{"source":a,"target":b,**v} for a,b,v in graph.edges(data=True)],
            "suspicious":sorted(suspects),"clusters":components}
