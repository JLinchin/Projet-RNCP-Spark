#!/usr/bin/env python3
"""
Producteur Kafka : publie le flux de transactions (JSON) dans le topic
`transactions` à débit contrôlé, pour simuler un flux transactionnel temps réel.

- Clé de message = compte émetteur (nameOrig) : toutes les opérations d'un même
  compte arrivent dans la même partition, dans l'ordre.
- acks=all + retries : aucune perte silencieuse côté producteur.
- Le flux contient volontairement quelques doublons et enregistrements
  défectueux afin de démontrer le nettoyage réalisé par Spark Streaming.

Usage (lancé automatiquement par run.sh) :
    python3 producer/producer.py                 # paramètres de config/config.ini
    python3 producer/producer.py --dry-run out.jsonl  # écrit le flux dans un fichier
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "spark"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from common import Timer, get_logger, load_config, output_dir, write_json  # noqa: E402
from transaction_generator import (GeneratorConfig, TransactionSimulator,  # noqa: E402
                                   load_paysim_csv, paysim_available)

log = get_logger("producer")


def build_stream(cfg):
    """Construit le flux à publier (simulateur ou PaySim réel) et ses statistiques."""
    gen_cfg = GeneratorConfig.from_configparser(cfg)
    sim = TransactionSimulator(gen_cfg)
    paysim_path = cfg.get("producer", "paysim_csv", fallback="")
    if paysim_available(paysim_path):
        log.info("Fichier PaySim détecté (%s) : utilisation des données réelles", paysim_path)
        records = load_paysim_csv(paysim_path, gen_cfg.n_transactions, gen_cfg.simulation_start, gen_cfg.seed)
        source = "paysim_kaggle"
    else:
        records = sim.generate()
        source = "simulateur_paysim"
    stats = {
        "source": source,
        "clean_transactions": len(records),
        "fraud_transactions": sum(r["isFraud"] for r in records),
    }
    return sim.stream(records), stats


def encode(item) -> tuple[bytes, bytes]:
    if isinstance(item, dict):
        key = (item.get("nameOrig") or "unknown").encode()
        return key, json.dumps(item, separators=(",", ":")).encode("utf-8")
    return b"malformed", str(item).encode("utf-8")


def run(cfg, dry_run_path: str | None = None) -> dict:
    stream, stats = build_stream(cfg)
    rate = cfg.getint("producer", "rate_per_second", fallback=1000)
    topic = cfg.get("kafka", "topic")
    timer = Timer()
    sent = errors = 0

    if dry_run_path:
        with open(dry_run_path, "w", encoding="utf-8") as fh:
            for item in stream:
                fh.write(encode(item)[1].decode("utf-8") + "\n")
                sent += 1
    else:
        from kafka import KafkaProducer
        producer = None
        for attempt in range(1, 31):
            try:
                producer = KafkaProducer(
                    bootstrap_servers=cfg.get("kafka", "bootstrap_servers"),
                    acks="all", retries=5, linger_ms=20, batch_size=64 * 1024,
                    compression_type="gzip", max_in_flight_requests_per_connection=1,
                )
                break
            except Exception as exc:
                log.warning("Kafka indisponible (tentative %d/30) : %s", attempt, exc)
                time.sleep(2)
        if producer is None:
            raise RuntimeError("Impossible de se connecter à Kafka")

        def on_error(exc):
            nonlocal errors
            errors += 1
            log.error("Échec d'envoi : %s", exc)

        chunk = max(1, rate // 10)
        next_tick = time.perf_counter()
        for item in stream:
            key, value = encode(item)
            producer.send(topic, key=key, value=value).add_errback(on_error)
            sent += 1
            if sent % chunk == 0:
                next_tick += chunk / rate
                delay = next_tick - time.perf_counter()
                if delay > 0:
                    time.sleep(delay)
            if sent % 5000 == 0:
                log.info("%6d messages publiés (%.0f msg/s)", sent, sent / max(timer.elapsed, 1e-6))
        producer.flush()
        producer.close()

    stats.update({
        "messages_sent": sent,
        "send_errors": errors,
        "injected_noise_messages": sent - stats["clean_transactions"],
        "duration_s": timer.elapsed,
        "throughput_msg_s": round(sent / max(timer.elapsed, 1e-6), 1),
        "topic": topic,
    })
    return stats


def main() -> int:
    parser = argparse.ArgumentParser(description="Producteur Kafka de transactions")
    parser.add_argument("--dry-run", metavar="FICHIER", help="écrit le flux dans un fichier au lieu de Kafka")
    args = parser.parse_args()

    cfg = load_config()
    stats = run(cfg, args.dry_run)
    log.info("Terminé : %s", json.dumps(stats, ensure_ascii=False))
    out = output_dir(cfg, "logs")
    write_json(os.path.join(out, "producer_stats.json"), stats)
    if not args.dry_run:
        with open(os.path.join(output_dir(cfg), ".producer_done"), "w") as fh:
            fh.write(str(time.time()))
    return 0 if stats["send_errors"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
