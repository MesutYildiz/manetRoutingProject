"""
Traffic Generator for MANET Simulator
Supports single, burst, and CBR (Constant Bit Rate) traffic patterns
"""
import time
from typing import Callable, Optional
from models import Event

class TrafficGenerator:
    def __init__(self, simulator):
        self.simulator = simulator
        self.active = False
        self.mode = None
        self.scheduled_events = []
        self.total_packets = 0
        self.sent_packets = 0
        self.start_time = 0
        self.cancel_requested = False
    
    def single(self, src: str, dst: str, payload: str = "Single packet"):
        """
        Send a single packet
        
        Args:
            src: Source node ID
            dst: Destination node ID
            payload: Packet payload
        """
        self.mode = "single"
        self.total_packets = 1
        self.sent_packets = 0
        self.active = True
        self.cancel_requested = False
        
        # Send immediately
        self.simulator.send_packet(src, dst, payload, 64)
        self.sent_packets = 1
        self.active = False
        
        return True
    
    def burst(self, src: str, dst: str, count: int, interval_ms: float):
        """
        Send a burst of packets with specified interval
        
        Args:
            src: Source node ID
            dst: Destination node ID
            count: Number of packets to send
            interval_ms: Interval between packets in milliseconds
        """
        self.mode = "burst"
        self.total_packets = count
        self.sent_packets = 0
        self.active = True
        self.cancel_requested = False
        self.scheduled_events = []
        
        current_time = self.simulator.discrete_simulator.current_simulation_time
        interval_s = interval_ms / 1000.0
        
        for i in range(count):
            schedule_time = current_time + i * interval_s
            
            # Capture variables in closure
            def send_packet(idx=i, s=src, d=dst):
                if not self.cancel_requested:
                    self.simulator.send_packet(s, d, f"Burst-{idx}", 64)
                    self.sent_packets += 1
                    if self.sent_packets >= self.total_packets:
                        self.active = False
            
            event = Event(
                event_type="SEND_DATA_PACKET",
                timestamp=schedule_time,
                source_node=src,
                target_node=dst,
                data={'callback': send_packet, 'traffic_gen': True}
            )
            self.simulator.discrete_simulator.schedule_event(event)
            self.scheduled_events.append(event)
        
        return True
    
    def cbr(self, src: str, dst: str, rate_pps: float, duration_s: float):
        """
        Send Constant Bit Rate traffic
        
        Args:
            src: Source node ID
            dst: Destination node ID
            rate_pps: Packets per second
            duration_s: Duration in seconds
        """
        self.mode = "cbr"
        self.total_packets = int(rate_pps * duration_s)
        self.sent_packets = 0
        self.active = True
        self.cancel_requested = False
        self.scheduled_events = []
        
        current_time = self.simulator.discrete_simulator.current_simulation_time
        interval_s = 1.0 / rate_pps
        
        for i in range(self.total_packets):
            schedule_time = current_time + i * interval_s
            
            # Capture variables in closure
            def send_packet(idx=i, s=src, d=dst):
                if not self.cancel_requested:
                    self.simulator.send_packet(s, d, f"CBR-{idx}", 64)
                    self.sent_packets += 1
                    if self.sent_packets >= self.total_packets:
                        self.active = False
            
            event = Event(
                event_type="SEND_DATA_PACKET",
                timestamp=schedule_time,
                source_node=src,
                target_node=dst,
                data={'callback': send_packet, 'traffic_gen': True}
            )
            self.simulator.discrete_simulator.schedule_event(event)
            self.scheduled_events.append(event)
        
        return True
    
    def cancel(self):
        """Cancel ongoing traffic generation"""
        self.cancel_requested = True
        self.active = False
        self.scheduled_events.clear()
    
    def get_progress(self) -> float:
        """Get progress as percentage (0-100)"""
        if self.total_packets == 0:
            return 0.0
        return 100.0 * self.sent_packets / self.total_packets
    
    def is_active(self) -> bool:
        """Check if traffic generation is active"""
        return self.active and not self.cancel_requested
    
    def get_status(self) -> dict:
        """Get current status"""
        return {
            'mode': self.mode,
            'active': self.active,
            'total': self.total_packets,
            'sent': self.sent_packets,
            'progress': self.get_progress()
        }


