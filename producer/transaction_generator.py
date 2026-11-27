"""
Simulateur de transactions financières au format PaySim.

Le jeu PaySim (Kaggle) n'étant pas téléchargeable sans authentification, ce
module génère un flux synthétique reproductible (graine fixe) qui respecte son
schéma (step, type, amount, nameOrig, oldbalanceOrg, newbalanceOrig, nameDest,
oldbalanceDest, newbalanceDest, isFraud, isFlaggedFraud) et ajoute un horodatage
et un identifiant unique.

Scénarios de fraude injectés (étiquette isFraud = 1) :
  A. Prise de contrôle de compte : le fraudeur vide le compte de la victime par
     virement (TRANSFER) vers un compte "mule", puis la mule retire les fonds
     (CASH_OUT) et en reverse une partie à un compte collecteur.
  B. Rafale nocturne : plusieurs virements rapprochés, de nuit, vers des mules
     différentes jusqu'à épuisement du solde.
Les mules d'un même réseau partagent un collecteur : ces structures en étoile
sont celles que l'analyse de graphe (Gephi : degré, modularité) doit révéler.

Le simulateur introduit aussi du "bruit" réaliste (gros virements légitimes,
opérations nocturnes légitimes, incohérences de soldes à la PaySim) afin que la
détection ne soit pas triviale.
"""
from __future__ import annotations

import csv
import itertools
import json
import math
import os
import random
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Dict, Iterator, List, Optional

TRANSACTION_TYPES = ["PAYMENT", "TRANSFER", "CASH_OUT", "CASH_IN", "DEBIT"]
LEGIT_TYPE_WEIGHTS = {"CASH_OUT": 0.34, "PAYMENT": 0.35, "CASH_IN": 0.21, "TRANSFER": 0.08, "DEBIT": 0.02}
DEBIT_TYPES = {"PAYMENT", "TRANSFER", "CASH_OUT", "DEBIT"}
FLAG_THRESHOLD = 200_000.0

REQUIRED_FIELDS = ("transaction_id", "timestamp", "type", "amount", "nameOrig", "nameDest")


@dataclass
class GeneratorConfig:
    n_transactions: int = 50_000
    n_customers: int = 4_000
    n_merchants: int = 600
    n_agents: int = 150
    victim_ratio: float = 0.035
    n_mule_rings: int = 4
    mules_per_ring: int = 6
    simulation_days: int = 3
    simulation_start: datetime = field(default_factory=lambda: datetime(2026, 11, 2, tzinfo=timezone.utc))
    malformed_ratio: float = 0.004
    duplicate_ratio: float = 0.003
    seed: int = 42

    @classmethod
    def from_configparser(cls, cfg) -> "GeneratorConfig":
        p = cfg["producer"]
        start = datetime.fromisoformat(p.get("simulation_start", "2026-11-02T00:00:00"))
        if start.tzinfo is None:
            start = start.replace(tzinfo=timezone.utc)
        return cls(
            n_transactions=p.getint("n_transactions", 50_000),
            n_customers=p.getint("n_customers", 4_000),
            n_merchants=p.getint("n_merchants", 600),
            n_agents=p.getint("n_agents", 150),
            victim_ratio=p.getfloat("victim_ratio", 0.035),
            n_mule_rings=p.getint("n_mule_rings", 4),
            mules_per_ring=p.getint("mules_per_ring", 6),
            simulation_days=p.getint("simulation_days", 3),
            simulation_start=start,
            malformed_ratio=p.getfloat("malformed_ratio", 0.004),
            duplicate_ratio=p.getfloat("duplicate_ratio", 0.003),
            seed=cfg.getint("general", "seed", fallback=42),
        )


@dataclass
class _Intent:
    """Opération planifiée avant la simulation des soldes."""
    ts: datetime
    type: str
    orig: str
    dest: str
    amount: Optional[float] = None
    drain_fraction: Optional[float] = None
    is_fraud: int = 0
    hide_dest_balance: bool = False


def iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def validate_transaction(record: dict) -> bool:
    """Contrôle de qualité côté producteur (mêmes règles que le nettoyage Spark)."""
    try:
        if not all(record.get(k) not in (None, "") for k in REQUIRED_FIELDS):
            return False
        amount = record["amount"]
        if isinstance(amount, bool) or not isinstance(amount, (int, float)) or not math.isfinite(amount) or amount <= 0:
            return False
        if record["type"] not in TRANSACTION_TYPES:
            return False
        datetime.strptime(record["timestamp"], "%Y-%m-%dT%H:%M:%SZ")
        return True
    except (TypeError, ValueError, KeyError):
        return False


class TransactionSimulator:
    def __init__(self, config: GeneratorConfig):
        self.cfg = config
        self.rng = random.Random(config.seed)
        self.horizon_s = config.simulation_days * 86_400
        self._build_population()

    def _new_id(self, prefix: str, used: set) -> str:
        while True:
            candidate = f"{prefix}{self.rng.randint(10**8, 10**10 - 1)}"
            if candidate not in used:
                used.add(candidate)
                return candidate

    def _build_population(self) -> None:
        cfg, rng, used = self.cfg, self.rng, set()
        self.customers = [self._new_id("C", used) for _ in range(cfg.n_customers)]
        self.merchants = [self._new_id("M", used) for _ in range(cfg.n_merchants)]
        self.agents = [self._new_id("C", used) for _ in range(cfg.n_agents)]

        self.rings: List[Dict[str, object]] = []
        for _ in range(cfg.n_mule_rings):
            mules = [self._new_id("C", used) for _ in range(cfg.mules_per_ring)]
            collector = self._new_id("C", used)
            self.rings.append({"mules": mules, "collector": collector})
        self.mules = [m for r in self.rings for m in r["mules"]]
        self.collectors = [r["collector"] for r in self.rings]

        self.profile = {}
        for c in self.customers:
            self.profile[c] = {
                "balance": round(rng.lognormvariate(9.6, 1.1), 2),
                "pay_mu": rng.gauss(4.4, 0.5),
                "activity": rng.lognormvariate(0.0, 0.6),
                "merchants": rng.sample(self.merchants, rng.randint(3, 8)),
                "friends": rng.sample(self.customers, rng.randint(2, 5)),
            }
        self.balances: Dict[str, float] = {c: self.profile[c]["balance"] for c in self.customers}
        for a in self.agents:
            self.balances[a] = round(rng.uniform(2e6, 8e6), 2)
        for m in self.mules + self.collectors:
            self.balances[m] = round(rng.uniform(50, 800), 2)
        self.activity_cum_weights = list(itertools.accumulate(self.profile[c]["activity"] for c in self.customers))

        n_victims = max(1, int(cfg.n_customers * cfg.victim_ratio))
        self.victims = rng.sample(self.customers, n_victims)

    def _random_time(self, night: Optional[bool] = None) -> datetime:
        """Horodatage avec rythme jour/nuit (activité faible entre 0h et 6h)."""
        rng = self.rng
        day = rng.randrange(self.cfg.simulation_days)
        if night is True:
            hour = rng.randint(0, 5)
        elif night is False:
            hour = rng.randint(8, 21)
        else:
            hour = rng.choices(range(24), weights=[1, 0.6, 0.4, 0.4, 0.5, 0.8, 2, 4, 6, 7, 7, 7,
                                                   8, 7, 7, 7, 7, 7, 8, 8, 7, 5, 3, 2])[0]
        return self.cfg.simulation_start + timedelta(days=day, hours=hour,
                                                     seconds=rng.randrange(3600))

    def _clip(self, ts: datetime) -> datetime:
        end = self.cfg.simulation_start + timedelta(seconds=self.horizon_s - 1)
        return min(ts, end)

    def _fraud_intents(self) -> List[_Intent]:
        rng, intents = self.rng, []
        for victim in self.victims:
            ring = rng.choice(self.rings)
            if rng.random() < 0.7:
                camouflage = rng.random() < 0.25
                t0 = self._random_time(night=False if camouflage else (rng.random() < 0.6))
                mule = rng.choice(ring["mules"])
                frac = rng.uniform(0.80, 0.95) if camouflage else 1.0
                intents.append(_Intent(t0, "TRANSFER", victim, mule, drain_fraction=frac, is_fraud=1,
                                       hide_dest_balance=rng.random() < 0.7))
                t1 = self._clip(t0 + timedelta(minutes=rng.randint(5, 180)))
                intents.append(_Intent(t1, "CASH_OUT", mule, rng.choice(self.agents),
                                       drain_fraction=rng.uniform(0.55, 0.85), is_fraud=1))
                t2 = self._clip(t1 + timedelta(minutes=rng.randint(10, 240)))
                intents.append(_Intent(t2, "TRANSFER", mule, ring["collector"],
                                       drain_fraction=rng.uniform(0.85, 1.0), is_fraud=1,
                                       hide_dest_balance=rng.random() < 0.5))
            else:
                t = self._random_time(night=True)
                n_burst = rng.randint(3, 6)
                for i in range(n_burst):
                    mule = rng.choice(self.mules)
                    frac = 1.0 if i == n_burst - 1 else rng.uniform(0.3, 0.5)
                    intents.append(_Intent(self._clip(t), "TRANSFER", victim, mule, drain_fraction=frac,
                                           is_fraud=1, hide_dest_balance=rng.random() < 0.6))
                    t += timedelta(minutes=rng.randint(2, 12))
        for collector in self.collectors:
            for _ in range(rng.randint(3, 6)):
                intents.append(_Intent(self._random_time(), "CASH_OUT", collector, rng.choice(self.agents),
                                       drain_fraction=rng.uniform(0.6, 0.95), is_fraud=1))
        return intents

    def _legit_amount(self, tx_type: str, customer: str) -> float:
        rng, prof = self.rng, self.profile.get(customer)
        if tx_type == "PAYMENT":
            mu = prof["pay_mu"] if prof else 4.2
            return rng.lognormvariate(mu, 0.7)
        if tx_type == "TRANSFER":
            if rng.random() < 0.03:
                return rng.uniform(40_000, 350_000)
            return rng.lognormvariate(7.0, 1.0)
        if tx_type == "CASH_OUT":
            return rng.lognormvariate(6.0, 0.9)
        if tx_type == "CASH_IN":
            return rng.lognormvariate(6.4, 0.9)
        return rng.lognormvariate(4.0, 0.6)

    def _legit_intents(self, n: int) -> List[_Intent]:
        rng, intents = self.rng, []
        types, weights = zip(*LEGIT_TYPE_WEIGHTS.items())
        type_cum = list(itertools.accumulate(weights))
        for _ in range(n):
            tx_type = rng.choices(types, cum_weights=type_cum)[0]
            if rng.random() < 0.004:
                customer = rng.choice(self.mules)
                tx_type = "PAYMENT"
            else:
                customer = rng.choices(self.customers, cum_weights=self.activity_cum_weights)[0]
            prof = self.profile.get(customer)
            if tx_type == "PAYMENT":
                pool = prof["merchants"] if prof and rng.random() < 0.8 else self.merchants
                dest = rng.choice(pool)
            elif tx_type == "TRANSFER":
                pool = prof["friends"] if prof and rng.random() < 0.85 else self.customers
                dest = rng.choice(pool)
                if dest == customer:
                    dest = rng.choice([c for c in self.customers[:50] if c != customer])
            else:
                dest = rng.choice(self.agents)
            ts = self._random_time()
            intents.append(_Intent(ts, tx_type, customer, dest,
                                   amount=round(self._legit_amount(tx_type, customer), 2),
                                   hide_dest_balance=(tx_type == "TRANSFER" and rng.random() < 0.03)))
        return intents

    def generate(self) -> List[dict]:
        """Retourne la liste des transactions propres, triées par horodatage."""
        fraud = self._fraud_intents()
        intents = fraud + self._legit_intents(max(0, self.cfg.n_transactions - len(fraud)))
        intents.sort(key=lambda it: it.ts)

        records: List[dict] = []
        start = self.cfg.simulation_start
        for it in intents:
            old_o = self.balances.get(it.orig, 0.0)
            if it.drain_fraction is not None:
                amount = round(old_o * it.drain_fraction, 2)
                if amount < 1.0:
                    continue
            else:
                amount = it.amount
            if it.type in DEBIT_TYPES:
                new_o = round(max(0.0, old_o - amount), 2)
            else:
                new_o = round(old_o + amount, 2)
            self.balances[it.orig] = new_o

            if it.dest.startswith("M"):
                old_d = new_d = 0.0
            else:
                old_d = self.balances.get(it.dest, 0.0)
                new_d = round(max(0.0, old_d - amount), 2) if it.type == "CASH_IN" else round(old_d + amount, 2)
                self.balances[it.dest] = new_d
                if it.hide_dest_balance:
                    old_d = new_d = 0.0

            records.append({
                "transaction_id": None,
                "step": int((it.ts - start).total_seconds() // 3600) + 1,
                "timestamp": iso(it.ts),
                "type": it.type,
                "amount": amount,
                "nameOrig": it.orig,
                "oldbalanceOrg": round(old_o, 2),
                "newbalanceOrig": new_o,
                "nameDest": it.dest,
                "oldbalanceDest": round(old_d, 2),
                "newbalanceDest": round(new_d, 2),
                "isFraud": it.is_fraud,
                "isFlaggedFraud": int(it.type == "TRANSFER" and amount > FLAG_THRESHOLD),
            })
        for i, rec in enumerate(records, start=1):
            rec["transaction_id"] = f"TX{i:08d}"
        return records

    def stream(self, records: Optional[List[dict]] = None) -> Iterator[object]:
        """Flux à publier : transactions + doublons + enregistrements défectueux.

        Renvoie des dict (sérialisés en JSON par le producteur) ou des str
        (JSON volontairement invalide)."""
        rng = random.Random(self.cfg.seed + 1)
        records = records if records is not None else self.generate()
        bad_id = 0
        for rec in records:
            yield rec
            if rng.random() < self.cfg.duplicate_ratio:
                yield dict(rec)
            if rng.random() < self.cfg.malformed_ratio:
                bad_id += 1
                yield self._malformed(rec, bad_id, rng)

    @staticmethod
    def _malformed(rec: dict, idx: int, rng: random.Random) -> object:
        bad = dict(rec, transaction_id=f"BAD{idx:06d}")
        kind = rng.choice(["missing_amount", "negative_amount", "unknown_type", "bad_timestamp", "invalid_json", "missing_dest"])
        if kind == "missing_amount":
            bad.pop("amount")
        elif kind == "negative_amount":
            bad["amount"] = -abs(rec["amount"])
        elif kind == "unknown_type":
            bad["type"] = "WIRE_X"
        elif kind == "bad_timestamp":
            bad["timestamp"] = "32/13/2026 25:61"
        elif kind == "missing_dest":
            bad["nameDest"] = None
        else:
            return json.dumps(bad)[: rng.randint(20, 60)]
        return bad


def load_paysim_csv(path: str, limit: int, start: datetime, seed: int = 42) -> List[dict]:
    """Charge le vrai jeu PaySim (Kaggle) s'il est déposé dans data/paysim/."""
    rng = random.Random(seed)
    out: List[dict] = []
    with open(path, newline="", encoding="utf-8") as fh:
        for i, row in enumerate(csv.DictReader(fh), start=1):
            if i > limit:
                break
            step = int(row["step"])
            ts = start + timedelta(hours=step - 1, seconds=rng.randrange(3600))
            out.append({
                "transaction_id": f"PS{i:08d}",
                "step": step,
                "timestamp": iso(ts),
                "type": row["type"],
                "amount": float(row["amount"]),
                "nameOrig": row["nameOrig"],
                "oldbalanceOrg": float(row["oldbalanceOrg"]),
                "newbalanceOrig": float(row["newbalanceOrig"]),
                "nameDest": row["nameDest"],
                "oldbalanceDest": float(row["oldbalanceDest"]),
                "newbalanceDest": float(row["newbalanceDest"]),
                "isFraud": int(row["isFraud"]),
                "isFlaggedFraud": int(row["isFlaggedFraud"]),
            })
    out.sort(key=lambda r: r["timestamp"])
    return out


def paysim_available(path: Optional[str]) -> bool:
    return bool(path) and os.path.isfile(path)
