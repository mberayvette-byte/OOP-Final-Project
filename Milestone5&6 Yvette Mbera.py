#SCM223-1356/2024  from
#BST Group9(2.2B):
#SCM223-1357/2024 June Akinyi
#SCM223-0293/2024 Meimuna Abdikadir
#SCM223-0208/2024 Wilkista Ngugi
#SCM223-1588/2024 Ashleen Kavaya
#SCM223-0245/2024 Ombere Hendrika
#SCM223-0203/2024 Susan Ochieng
#SCM223-1356/2024 Yvette Mbera
import datetime
import time
import abc
import random
import threading
import queue
import json
from functools import reduce

# System Error Handling & Reliability

class TimeSeriesError(Exception):
    """Base exception for ensuring system stability during data ingestion."""
    def __init__(self, message, node_id):
        self.message = message
        self.node_id = node_id
        super().__init__(self.message)

class DataLimitError(TimeSeriesError):
    """Triggered when memory buffers reach maximum capacity."""
    pass

# Analysis Strategies (Design Patterns) 

class AnalysisStrategy(metaclass=abc.ABCMeta):
    """Abstract strategy for modular mathematical processing."""
    @abc.abstractmethod
    def run_calculation(self, data):
        pass

class AverageWeatherStrategy(AnalysisStrategy):
    """Standard mean calculation for environmental metrics."""
    def run_calculation(self, data):
        return round(sum(data) / len(data), 2) if data else 0

class MarketTrendStrategy(AnalysisStrategy):
    """Analyzes directionality in financial time-series data."""
    def run_calculation(self, data):
        if len(data) < 3: return "Accumulating Data..."
        delta = data[-1] - data[0]
        return "Bullish Trend" if delta > 0 else "Bearish Trend"

#  Core Data Structures 

class TimeSeriesEntry:
    """The fundamental unit of data within the processing engine."""
    def __init__(self, value, source):
        self.timestamp = datetime.datetime.now()
        self.value = float(value)
        self.source = source

    def to_map(self):
        """Serializes entry for external storage or JSON export."""
        return {
            "timestamp": self.timestamp.strftime("%Y-%m-%d %H:%M:%S"),
            "value": self.value,
            "source": self.source
        }

    def __repr__(self):
        return f"[{self.timestamp.strftime('%H:%M:%S')}] {self.source}: {self.value}"

# Base Processor Foundation 

class DataNode(metaclass=abc.ABCMeta):
    """Primary abstraction for all system processing nodes."""
    def __init__(self, node_id):
        self.node_id = node_id
        self._buffer = []  # Private encapsulated storage
        self.strategy = AverageWeatherStrategy()
        self.is_active = True

    @abc.abstractmethod
    def execute_logic(self):
        """Must be implemented by concrete subclasses."""
        pass

    def load_data(self, val):
        """Ingests new points into the local node buffer."""
        if len(self._buffer) >= 500:
            raise DataLimitError("Maximum node buffer exceeded", self.node_id)
        
        entry = TimeSeriesEntry(val, self.node_id)
        self._buffer.append(entry)

    def get_stream(self):
        """Functional extraction of numeric values from the entry objects."""
        return list(map(lambda x: x.value, self._buffer))

# Research & Innovation Subsystem 

class AdvancedResearchNode(DataNode):
    """
    RESEARCH ADDITION: Implements statistical drift and anomaly detection.
    This layer adds 'intelligence' to the basic data nodes.
    """
    def __init__(self, node_id, sensitivity=2.0):
        super().__init__(node_id)
        self.sensitivity = sensitivity

    def detect_anomalies(self):
        """Uses Z-Score logic to identify significant deviations in data."""
        data = self.get_stream()
        if len(data) < 10: return []
        
        mean = sum(data) / len(data)
        variance = sum((x - mean) ** 2 for x in data) / len(data)
        std_dev = variance ** 0.5
        
        # Identify points that fall outside the sensitivity threshold
        return list(filter(lambda x: abs(x - mean) > (self.sensitivity * std_dev), data))

    def get_moving_average(self, window=3):
        """Research Feature: Data smoothing for trend analysis."""
        data = self.get_stream()
        if len(data) < window: return data
        return [sum(data[i:i+window])/window for i in range(len(data)-window+1)]

    def execute_logic(self):
        anomalies = self.detect_anomalies()
        if anomalies:
            return f"Status: Alert! {len(anomalies)} anomalies detected."
        return "Status: Operational (Stable)"

#  High-Performance Concurrency Engine 

class ParallelProcessingHub:
    """
    CONCURRENCY ADDITION: Manages multi-threaded data ingestion.
    Allows the system to scale by processing multiple nodes in parallel.
    """
    def __init__(self):
        self.task_queue = queue.Queue()
        self.results_log = []
        self._active = True
        self._lock = threading.Lock()

    def _worker_thread(self):
        """Background process that handles node updates."""
        while self._active:
            try:
                # Retrieve node and data from thread-safe queue
                node, raw_val = self.task_queue.get(timeout=1)
                node.load_data(raw_val)
                
                # Process the node's specific logic
                output = node.execute_logic()
                
                with self._lock:
                    self.results_log.append(f"Node {node.node_id} Update: {output}")
                
                self.task_queue.task_done()
            except queue.Empty:
                continue
            except TimeSeriesError as e:
                print(f"CRITICAL: {e.message} in {e.node_id}")

    def boot_engine(self, thread_count=3):
        """Starts the background worker pool."""
        self.pool = []
        for _ in range(thread_count):
            t = threading.Thread(target=self._worker_thread)
            t.daemon = True
            t.start()
            self.pool.append(t)

    def dispatch_simulation(self, nodes, cycles=100):
        """Simulates high-frequency data arrival across the system."""
        print(f"Starting engine with {len(nodes)} nodes...")
        for _ in range(cycles):
            for n in nodes:
                # Generate random realistic data
                mock_val = random.uniform(20.0, 45.0)
                self.task_queue.put((n, mock_val))
            time.sleep(0.05)
        
        self.task_queue.join()
        print("Batch simulation successfully processed.")

#  Real-World Concrete Implementations 

class WeatherStation(AdvancedResearchNode):
    """Processes temperature and humidity time-series."""
    def execute_logic(self):
        base_status = super().execute_logic()
        vals = self.get_stream()
        avg = self.strategy.run_calculation(vals)
        return f"🌦️ Weather Report -> Avg: {avg}°C | {base_status}"

class FinancialIndex(AdvancedResearchNode):
    """Processes asset prices and market volatility."""
    def execute_logic(self):
        base_status = super().execute_logic()
        vals = self.get_stream()
        trend = self.strategy.run_calculation(vals)
        return f"💹 Market Watch -> {trend} | {base_status}"

# Main System Execution 

if __name__ == "__main__":
    print("="*65)
    print("      GROUP 9: TIME-SERIES ANALYTICS ENGINE (FINAL VERSION)      ")
    print("="*65)

    # 1. Setup the Multi-Threaded Engine
    hub = ParallelProcessingHub()
    hub.boot_engine(thread_count=4)

    # 2. Instantiate Systems
    nairobi_sensor = WeatherStation("NBO-MET-01")
    bitcoin_tracker = FinancialIndex("BTC-USD")
    
    # 3. Dynamic Strategy Assignment
    bitcoin_tracker.strategy = MarketTrendStrategy()

    # 4. Execute Parallel Processing Session
    active_nodes = [nairobi_sensor, bitcoin_tracker]
    hub.dispatch_simulation(active_nodes, cycles=25)

    # 5. Final Reporting and Research Output
    print("\n" + "="*65)
    print("                    FINAL SYSTEM SUMMARY                        ")
    print("="*65)

    for node in active_nodes:
        history = node.get_stream()
        # Use functional programming for a quick total
        cumulative = reduce(lambda x, y: x + y, history)
        
        print(f"Node ID: {node.node_id}")
        print(f"Data Points Captured: {len(history)}")
        print(f"Cumulative Impact: {cumulative:.2f}")
        print(f"Research Analytics: {node.execute_logic()}")
        
        # Demonstrate data smoothing (Moving Average)
        smooth_data = node.get_moving_average(window=5)
        print(f"Smoothed Data (Last 3): {smooth_data[-3:]}")
        
# FIXED PERSISTENCE LOGIC 
        filename = f"{node.node_id}_log.json"
        try:
            with open(filename, 'w') as f:
                json.dump([e.to_map() for e in node._buffer], f, indent=2)
            print(f"Persistence: Local snapshot created at {filename}")
        except PermissionError:
            # This handles the Error 13 you saw in your screenshot
            print(f"⚠️ Persistence Notice: Permission denied for {filename}. (File may be open elsewhere)")
        except Exception as e:
            print(f"⚠️ Persistence Notice: Could not save due to: {e}")
        
        print("-" * 40)