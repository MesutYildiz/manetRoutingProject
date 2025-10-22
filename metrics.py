# metrics.py
from dataclasses import dataclass, field

@dataclass
class SimulationMetrics:
    generated: int = 0             # sadece DATA paket
    delivered: int = 0             # sadece DATA paket
    control_tx: int = 0            # RREQ/RREP/RERR/HELLO, ZRP intra/inter, flood kopyaları
    lat_sum: float = 0.0           # teslim olan DATA için toplam gecikme
    hops_sum: int = 0              # teslim olan DATA için toplam hop

class MetricsCollector:
    def __init__(self):
        self.reset()

    def reset(self):
        self.m = SimulationMetrics()

    # --- çağrılar ---
    def record_generated(self):
        self.m.generated += 1

    def record_control(self, n: int = 1):
        self.m.control_tx += n

    def record_delivered(self, latency: float, hops: int):
        self.m.delivered += 1
        self.m.lat_sum += latency
        self.m.hops_sum += hops

    # --- rapor ---
    def report(self) -> dict:
        delivered = max(1, self.m.delivered)
        return {
            "delivery_pct": 100.0 * (self.m.delivered / max(1, self.m.generated)),
            "avg_latency": self.m.lat_sum / delivered,
            "overhead": self.m.control_tx / delivered,
            "avg_hop": self.m.hops_sum / delivered,
            "packets": self.m.generated,
        }


