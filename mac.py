# mac.py
class MacQueue:
    def __init__(self, rate_pkts_per_s: float = 200.0):
        self.next_free = 0.0
        self.service = 1.0 / rate_pkts_per_s

    def schedule_tx_time(self, now: float) -> float:
        t = max(now, self.next_free)
        self.next_free = t + self.service
        return t


