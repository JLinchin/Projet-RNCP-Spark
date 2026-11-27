"""
PARTIE 2 (suite) - Export du Data Lab (MongoDB) vers Gephi + analyse de réseau

Lit les collections graph_nodes / graph_edges et produit, dans output/gephi/ :
  * trois vues du réseau, chacune en GEXF (ouverture directe dans Gephi) et en
    CSV "Nodes / Edges" (import par le Laboratoire de données de Gephi) :
      - full       : tous les flux entre comptes
      - transfers  : uniquement les virements entre clients (réseau P2P) ;
                     les mules y apparaissent comme des hubs SANS utiliser
                     l'étiquette de fraude
      - suspect    : sous-graphe des flux frauduleux avérés (enquête)
  * les indicateurs que Gephi calcule (degré, modularité/Louvain, PageRank) sont
    pré-calculés avec networkx et stockés comme attributs, ce qui permet de
    vérifier les résultats obtenus dans Gephi ;
  * les hubs et communautés sont réécrits dans MongoDB (graph_hubs,
    graph_communities) pour l'API ;
  * des aperçus PNG du réseau suspect (en attendant les captures Gephi).
"""
from __future__ import annotations

import csv
import os
import sys
from typing import Dict, List

import networkx as nx

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "spark"))
from common import (Timer, get_logger, get_mongo_db, load_config,  # noqa: E402
                    output_dir, record_run, upsert_documents, write_json)

log = get_logger("gephi")

PALETTE = ["#e6194b", "#3cb44b", "#4363d8", "#f58231", "#911eb4", "#46f0f0", "#f032e6", "#bcf60c",
           "#008080", "#9a6324", "#800000", "#808000", "#000075", "#fabebe", "#aaffc3", "#e6beff"]
NODE_FIELDS = ["account_type", "tx_in", "tx_out", "amount_in", "amount_out", "in_degree", "out_degree",
               "transfer_in_degree", "fraud_tx", "structural_hub", "suspect_subgraph"]


def hex_to_rgb(color: str) -> Dict[str, int]:
    color = color.lstrip("#")
    return {"r": int(color[0:2], 16), "g": int(color[2:4], 16), "b": int(color[4:6], 16), "a": 1.0}


def build_graph(nodes: Dict[str, dict], edges: List[dict]) -> nx.DiGraph:
    g = nx.DiGraph()
    for e in edges:
        for n in (e["source"], e["target"]):
            if n not in g:
                attrs = nodes.get(n, {})
                g.add_node(n, label=n, **{k: _plain(attrs.get(k)) for k in NODE_FIELDS})
        g.add_edge(e["source"], e["target"], weight=int(e["tx_count"]), total_amount=float(e["total_amount"]),
                   transfer_count=int(e.get("transfer_count", 0)), fraud_count=int(e.get("fraud_count", 0)),
                   types=",".join(e.get("types", [])))
    return g


def _plain(v):
    if v is None:
        return ""
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float, str)):
        return v
    return str(v)


def analyse(g: nx.DiGraph, seed: int, with_pagerank: bool = True) -> dict:
    """Indicateurs de réseau : degrés, PageRank, communautés de Louvain (modularité)."""
    in_deg, out_deg = dict(g.in_degree()), dict(g.out_degree())
    deg_centrality = nx.degree_centrality(g) if g.number_of_nodes() > 1 else {n: 0.0 for n in g}
    pagerank = nx.pagerank(g, weight="total_amount") if with_pagerank and g.number_of_edges() else {n: 0.0 for n in g}
    undirected = g.to_undirected()
    communities = nx.community.louvain_communities(undirected, weight="weight", seed=seed) if g.number_of_edges() else []
    modularity = nx.community.modularity(undirected, communities, weight="weight") if communities else 0.0
    membership = {n: i for i, comm in enumerate(sorted(communities, key=len, reverse=True)) for n in comm}
    for n in g.nodes:
        g.nodes[n].update({"in_degree_view": in_deg[n], "out_degree_view": out_deg[n],
                           "degree_centrality": round(deg_centrality[n], 6), "pagerank": round(pagerank.get(n, 0.0), 6),
                           "community": membership.get(n, -1)})
    return {"nodes": g.number_of_nodes(), "edges": g.number_of_edges(),
            "density": round(nx.density(g), 6), "communities": len(communities),
            "modularity": round(modularity, 4),
            "avg_degree": round(sum(in_deg.values()) * 2 / max(g.number_of_nodes(), 1), 3)}


def write_csv(g: nx.DiGraph, out: str, view: str) -> None:
    node_cols = NODE_FIELDS + ["in_degree_view", "out_degree_view", "degree_centrality", "pagerank", "community"]
    with open(os.path.join(out, f"{view}_nodes.csv"), "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["Id", "Label"] + node_cols)
        for n, a in g.nodes(data=True):
            w.writerow([n, n] + [a.get(c, "") for c in node_cols])
    with open(os.path.join(out, f"{view}_edges.csv"), "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["Source", "Target", "Type", "Weight", "total_amount", "transfer_count", "fraud_count", "types"])
        for s, t, a in g.edges(data=True):
            w.writerow([s, t, "Directed", a["weight"], a["total_amount"], a["transfer_count"], a["fraud_count"], a["types"]])


def write_gexf(g: nx.DiGraph, out: str, view: str, positions: Dict[str, tuple] | None = None) -> None:
    h = g.copy()
    max_deg = max((d for _, d in h.in_degree()), default=1) or 1
    for n, a in h.nodes(data=True):
        viz = {"color": hex_to_rgb(PALETTE[a.get("community", 0) % len(PALETTE)] if a.get("community", -1) >= 0 else "#9ca3af"),
               "size": 4.0 + 26.0 * h.in_degree(n) / max_deg}
        if positions and n in positions:
            x, y = positions[n]
            viz["position"] = {"x": float(x) * 1000, "y": float(y) * 1000, "z": 0.0}
        a["viz"] = viz
    nx.write_gexf(h, os.path.join(out, f"{view}.gexf"))


def draw_preview(g: nx.DiGraph, positions, path: str, title: str, hubs: List[str]) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(figsize=(13, 10))
    colors = [PALETTE[g.nodes[n].get("community", 0) % len(PALETTE)] for n in g.nodes]
    max_deg = max((d for _, d in g.in_degree()), default=1) or 1
    sizes = [15 + 600 * g.in_degree(n) / max_deg for n in g.nodes]
    nx.draw_networkx_edges(g, positions, ax=ax, alpha=0.25, width=0.6, arrows=False, edge_color="#6b7280")
    nx.draw_networkx_nodes(g, positions, ax=ax, node_color=colors, node_size=sizes, linewidths=0.3, edgecolors="#111827")
    nx.draw_networkx_labels(g, positions, labels={h: h for h in hubs if h in g}, font_size=8, ax=ax,
                            bbox={"facecolor": "white", "alpha": 0.7, "edgecolor": "none", "pad": 1})
    ax.set_title(title, fontsize=13)
    ax.axis("off")
    fig.tight_layout()
    fig.savefig(path, dpi=120)
    plt.close(fig)


def main() -> None:
    cfg = load_config()
    seed = cfg.getint("general", "seed")
    top_n = cfg.getint("graph", "top_hubs")
    timer = Timer()
    db = get_mongo_db(cfg)
    out = output_dir(cfg, "gephi")

    nodes = {d["_id"]: d for d in db.graph_nodes.find({}, {"_id": 1, **{k: 1 for k in NODE_FIELDS}})}
    edges = list(db.graph_edges.find({}, {"_id": 0, "source": 1, "target": 1, "tx_count": 1, "total_amount": 1,
                                          "transfer_count": 1, "fraud_count": 1, "types": 1, "suspect_subgraph": 1}))
    log.info("Extraction MongoDB : %d noeuds, %d arêtes", len(nodes), len(edges))
    if not edges:
        raise SystemExit("Aucune arête dans graph_edges : exécuter d'abord datalab_job.py")

    views = {
        "full": edges,
        "transfers": [e for e in edges if e.get("transfer_count", 0) > 0 and e["target"].startswith("C")],
        "suspect": [e for e in edges if e.get("suspect_subgraph")],
    }
    stats, graphs = {}, {}
    for view, view_edges in views.items():
        g = build_graph(nodes, view_edges)
        stats[view] = analyse(g, seed, with_pagerank=True)
        graphs[view] = g
        write_csv(g, out, view)
        positions = None
        if view == "suspect":
            positions = (nx.kamada_kawai_layout(g) if g.number_of_nodes() <= 1500
                         else nx.spring_layout(g, seed=seed))
        write_gexf(g, out, view, positions)
        if positions:
            hubs = [n for n, _ in sorted(g.in_degree(), key=lambda kv: kv[1], reverse=True)[:10]]
            draw_preview(g, positions, os.path.join(out, "apercu_reseau_suspect.png"),
                         "Sous-graphe des flux frauduleux - couleur = communauté (Louvain), taille = degré entrant", hubs)
        log.info("Vue %-9s : %s", view, stats[view])

    gt = graphs["transfers"]
    ranked = sorted(gt.nodes, key=lambda n: (gt.in_degree(n), gt.nodes[n]["pagerank"]), reverse=True)[:top_n]
    hubs = []
    for rank, n in enumerate(ranked, start=1):
        a = gt.nodes[n]
        hubs.append({"_id": n, "rank": rank, "account_id": n, "transfer_in_degree": gt.in_degree(n),
                     "out_degree": gt.out_degree(n), "pagerank": a["pagerank"], "community": a["community"],
                     "amount_in": a.get("amount_in", 0.0), "amount_out": a.get("amount_out", 0.0),
                     "fraud_tx": a.get("fraud_tx", 0), "is_fraud_involved": bool(a.get("fraud_tx", 0))})
    precision_at_n = sum(h["is_fraud_involved"] for h in hubs) / max(len(hubs), 1)
    db.graph_hubs.delete_many({})
    upsert_documents(db.graph_hubs, hubs)

    ego_nodes = set(ranked)
    for h in ranked:
        ego_nodes.update(gt.predecessors(h))
    ego = gt.subgraph(ego_nodes).copy()
    draw_preview(ego, nx.spring_layout(ego, seed=seed), os.path.join(out, "apercu_hubs_virements.png"),
                 f"Réseau de virements : les {top_n} plus forts degrés entrants et leurs émetteurs", ranked)

    gs = graphs["suspect"]
    comms: Dict[int, dict] = {}
    for n, a in gs.nodes(data=True):
        c = comms.setdefault(a["community"], {"_id": f"suspect-{a['community']}", "community": a["community"],
                                              "size": 0, "members": [], "hub": None, "hub_in_degree": -1})
        c["size"] += 1
        c["members"].append(n)
        if gs.in_degree(n) > c["hub_in_degree"]:
            c["hub"], c["hub_in_degree"] = n, gs.in_degree(n)
    for c in comms.values():
        sub = gs.subgraph(c["members"])
        c["internal_amount"] = round(sum(d["total_amount"] for _, _, d in sub.edges(data=True)), 2)
        c["members"] = c["members"][:200]
    db.graph_communities.delete_many({})
    upsert_documents(db.graph_communities, list(comms.values()))

    summary = {"duration_s": timer.elapsed, "views": stats, "top_hubs": [h["_id"] for h in hubs],
               "hub_precision_at_n": round(precision_at_n, 3), "suspect_communities": len(comms),
               "files": sorted(os.listdir(out))}
    write_json(os.path.join(out, "network_analysis.json"), {"summary": summary, "hubs": hubs})
    log.info("Hubs du réseau de virements (top %d) : %.0f %% impliqués dans une fraude avérée",
             top_n, 100 * precision_at_n)
    record_run(cfg, "partie2_gephi_export", summary)


if __name__ == "__main__":
    main()
