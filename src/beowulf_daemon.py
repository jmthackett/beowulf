#!/usr/bin/env python3
"""
beowulfd - Daemon for managing distributed GUI application allocation
"""

import argparse
import asyncio
import html
import json
import logging
import os
import socket
import stat
import subprocess
import sys
import time
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Deque, Dict, List, Optional

from aiohttp import web
import plotly.graph_objects as go
from plotly.offline import plot, get_plotlyjs
from tinyflux import TinyFlux, Point

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    stream=sys.stdout
)
logger = logging.getLogger('beowulfd')


@dataclass
class Host:
    """Represents a remote host"""
    hostname: str
    port: int = 22

    @classmethod
    def from_string(cls, line: str) -> 'Host':
        """Parse host from config line (hostname or hostname:port)"""
        parts = line.strip().split(':')
        hostname = parts[0]
        port = int(parts[1]) if len(parts) > 1 else 22
        return cls(hostname, port)


@dataclass
class ResourceMetrics:
    """Current resource metrics for a host"""
    cpu_percent: float
    memory_total_mb: float
    memory_used_mb: float
    memory_free_mb: float
    iowait: float
    timestamp: float


@dataclass
class ProcessInfo:
    """Information about a tracked process"""
    app: str
    pid: int
    host: str
    start_time: float


class Config:
    """Manages beowulfd configuration"""

    def __init__(self, base_dir: Path):
        self.base_dir = base_dir
        self.hosts_file = base_dir / "hosts"
        self.rc_file = base_dir / "beowulfdrc"
        self.polling_interval = 10.0
        self.sticky_apps: Dict[str, str] = {}

    def load(self):
        """Load configuration from files"""
        if not self.hosts_file.exists():
            raise FileNotFoundError(
                f"Hosts file not found: {self.hosts_file}\n"
                f"Please create it with one hostname[:port] per line"
            )

        # Load RC file if it exists
        if self.rc_file.exists():
            self._load_rc()

    def _load_rc(self):
        """Load beowulfdrc configuration"""
        with open(self.rc_file) as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith('#'):
                    continue

                if '=' in line:
                    key, value = line.split('=', 1)
                    key = key.strip()
                    value = value.strip()

                    if key == 'polling_interval':
                        self.polling_interval = float(value)
                    elif key.startswith('sticky.'):
                        app = key.split('.', 1)[1]
                        self.sticky_apps[app] = value

    def load_hosts(self) -> List[Host]:
        """Load hosts from configuration file"""
        hosts = []
        with open(self.hosts_file) as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith('#'):
                    hosts.append(Host.from_string(line))
        return hosts


class SSHMonitor:
    """Manages SSH connections and resource monitoring for hosts"""

    def __init__(self, host: Host):
        self.host = host
        self.process = None
        self.connected = False

    async def connect(self) -> bool:
        """Establish persistent SSH connection"""
        try:
            # Test if we can connect
            result = await asyncio.create_subprocess_exec(
                'ssh',
                '-o', 'BatchMode=yes',
                '-o', 'ConnectTimeout=5',
                '-p', str(self.host.port),
                self.host.hostname,
                'echo connected',
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE
            )
            stdout, stderr = await result.communicate()

            if result.returncode == 0:
                self.connected = True
                logger.info(f"Connected to {self.host.hostname}:{self.host.port}")
                return True
            else:
                logger.error(f"Failed to connect to {self.host.hostname}: {stderr.decode()}")
                return False
        except Exception as e:
            logger.error(f"Error connecting to {self.host.hostname}: {e}")
            return False

    async def get_metrics(self) -> Optional[ResourceMetrics]:
        """Get current resource metrics from host"""
        if not self.connected:
            return None

        try:
            # Collect metrics via remote Python script to avoid locale/tool issues
            cmd = r"""
            python3 - <<'PY'
import json
import time

def read_cpu_times():
    with open('/proc/stat', 'r', encoding='utf-8') as fh:
        for line in fh:
            if line.startswith('cpu '):
                parts = line.split()[1:]
                return [int(value) for value in parts]
    return None

def read_meminfo():
    info = {}
    with open('/proc/meminfo', 'r', encoding='utf-8') as fh:
        for line in fh:
            key, _, rest = line.partition(':')
            value = rest.strip().split()[0]
            if value.isdigit():
                info[key] = int(value)
    total = info.get('MemTotal', 0) / 1024
    available = info.get('MemAvailable', info.get('MemFree', 0)) / 1024
    used = max(0.0, total - available)
    return total, used, available

cpu_1 = read_cpu_times()
if cpu_1 is None:
    raise SystemExit(1)
time.sleep(0.5)
cpu_2 = read_cpu_times()
if cpu_2 is None:
    raise SystemExit(1)

diffs = [b - a for a, b in zip(cpu_1, cpu_2)]
total = sum(diffs) or 1
idle = diffs[3] if len(diffs) > 3 else 0
iowait = diffs[4] if len(diffs) > 4 else 0

cpu_percent = (total - idle) / total * 100
iowait_percent = iowait / total * 100

mem_total, mem_used, mem_free = read_meminfo()

print(json.dumps({
    "cpu_percent": cpu_percent,
    "memory_total_mb": mem_total,
    "memory_used_mb": mem_used,
    "memory_free_mb": mem_free,
    "iowait": iowait_percent
}))
PY
            """

            result = await asyncio.create_subprocess_exec(
                'ssh',
                '-o', 'BatchMode=yes',
                '-o', 'ConnectTimeout=5',
                '-p', str(self.host.port),
                self.host.hostname,
                'bash', '-c', cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE
            )

            stdout, stderr = await result.communicate()

            if result.returncode != 0:
                logger.error(f"Failed to get metrics from {self.host.hostname}: {stderr.decode()}")
                return None

            output = stdout.decode().strip()
            if not output:
                logger.error(f"Invalid metrics output from {self.host.hostname}: empty response")
                return None

            try:
                data = json.loads(output)
            except json.JSONDecodeError as exc:
                logger.error(f"Invalid metrics JSON from {self.host.hostname}: {exc}")
                return None

            return ResourceMetrics(
                cpu_percent=float(data['cpu_percent']),
                memory_total_mb=float(data['memory_total_mb']),
                memory_used_mb=float(data['memory_used_mb']),
                memory_free_mb=float(data['memory_free_mb']),
                iowait=float(data['iowait']),
                timestamp=time.time()
            )
        except Exception as e:
            logger.error(f"Error getting metrics from {self.host.hostname}: {e}")
            return None

    async def get_process_metrics(self, pid: int) -> Optional[Dict]:
        """Get metrics for a specific process"""
        if not self.connected:
            return None

        try:
            # Get process CPU and memory usage
            cmd = f"ps -p {pid} -o %cpu=,%mem=,rss= 2>/dev/null || echo ''"

            result = await asyncio.create_subprocess_exec(
                'ssh',
                '-o', 'BatchMode=yes',
                '-p', str(self.host.port),
                self.host.hostname,
                cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE
            )

            stdout, stderr = await result.communicate()
            output = stdout.decode().strip()

            if not output:
                # Process not found
                return None

            parts = output.split()
            if len(parts) >= 3:
                return {
                    'cpu_percent': float(parts[0]),
                    'memory_percent': float(parts[1]),
                    'memory_mb': float(parts[2]) / 1024,  # Convert KB to MB
                    'timestamp': time.time()
                }
        except Exception as e:
            logger.error(f"Error getting process metrics for PID {pid}: {e}")

        return None


class MetricsHTTPServer:
    """Simple aiohttp server that serves Plotly dashboards."""

    def __init__(self, daemon: 'Daemon', host: str, port: int):
        self.daemon = daemon
        self.host = host
        self.port = port
        self.runner: Optional[web.AppRunner] = None

    async def start(self):
        app = web.Application()
        app.add_routes([web.get('/', self.handle_dashboard)])

        self.runner = web.AppRunner(app)
        await self.runner.setup()

        site = web.TCPSite(self.runner, self.host, self.port)
        await site.start()
        logger.info(
            "Metrics dashboard available at http://%s:%s",
            self.host,
            self.port,
        )

    async def stop(self):
        if self.runner:
            await self.runner.cleanup()
            self.runner = None

    async def handle_dashboard(self, request: web.Request) -> web.Response:
        html_body = self.daemon.render_dashboard_html()
        return web.Response(text=html_body, content_type='text/html')


class Daemon:
    """Main daemon class for beowulfd"""

    def __init__(self, base_dir: Path, http_host: str = "127.0.0.1", http_port: int = 8080, enable_http: bool = True):
        self.base_dir = base_dir
        self.run_dir = base_dir / "run"
        self.socket_path = self.run_dir / "daemon"
        self.db_path = base_dir / "metrics.db"

        self.config = Config(base_dir)
        self.hosts: List[Host] = []
        self.monitors: Dict[str, SSHMonitor] = {}
        self.db: Optional[TinyFlux] = None
        self.processes: Dict[str, ProcessInfo] = {}  # key: f"{host}:{pid}"
        self.latest_host_metrics: Dict[str, ResourceMetrics] = {}
        self.app_memory_history: Dict[str, Deque[float]] = defaultdict(lambda: deque(maxlen=100))
        self.host_metrics_history: Dict[str, Deque[ResourceMetrics]] = defaultdict(lambda: deque(maxlen=500))
        self.http_host = http_host
        self.http_port = http_port
        self.enable_http = enable_http
        self.http_server: Optional[MetricsHTTPServer] = None
        self._plotly_js_cache: Optional[str] = None
        self.running = False

    def setup(self):
        """Set up directories and initialize daemon"""
        # Create directories
        self.base_dir.mkdir(parents=True, exist_ok=True)
        self.run_dir.mkdir(parents=True, exist_ok=True)

        # Set up TinyFlux database
        self.db = TinyFlux(str(self.db_path))

        # Load configuration
        self.config.load()
        self.hosts = self.config.load_hosts()

        if not self.hosts:
            raise ValueError("No hosts configured in hosts file")

        logger.info(f"Loaded {len(self.hosts)} hosts")

        # Initialize monitors
        for host in self.hosts:
            self.monitors[host.hostname] = SSHMonitor(host)

        # Prime caches with any historical metrics we already have on disk
        self.preload_historical_metrics()

    def _point_timestamp(self, point: Point) -> float:
        """Return a numeric timestamp from a TinyFlux point"""
        ts = getattr(point, 'time', None)
        if isinstance(ts, datetime):
            return ts.timestamp()
        try:
            return float(ts)
        except (TypeError, ValueError):
            return time.time()

    def preload_historical_metrics(self):
        """Warm in-memory caches from TinyFlux so allocations work immediately"""
        if not self.db or not hasattr(self.db, 'all'):
            return

        try:
            points = self.db.all()
        except Exception as exc:
            logger.warning(f"Unable to preload metrics from TinyFlux: {exc}")
            return

        for point in points:
            measurement = getattr(point, 'measurement', '')
            if not measurement:
                continue

            fields = getattr(point, 'fields', {})

            if measurement.startswith('host.'):
                host = measurement.split('.', 1)[1]
                try:
                    metrics = ResourceMetrics(
                        cpu_percent=float(fields.get('cpu_percent', 0.0)),
                        memory_total_mb=float(fields.get('memory_total_mb', 0.0)),
                        memory_used_mb=float(fields.get('memory_used_mb', 0.0)),
                        memory_free_mb=float(fields.get('memory_free_mb', 0.0)),
                        iowait=float(fields.get('iowait', 0.0)),
                        timestamp=self._point_timestamp(point)
                    )
                except (TypeError, ValueError):
                    continue

                current = self.latest_host_metrics.get(host)
                if not current or metrics.timestamp > current.timestamp:
                    self.latest_host_metrics[host] = metrics
                self.host_metrics_history[host].append(metrics)

            elif measurement.startswith('app.'):
                app = measurement.split('.', 1)[1]
                memory_mb = fields.get('memory_mb')
                if memory_mb is None:
                    continue
                try:
                    value = float(memory_mb)
                except (TypeError, ValueError):
                    continue
                self.app_memory_history[app].append(value)

    async def connect_hosts(self):
        """Connect to all configured hosts"""
        tasks = [monitor.connect() for monitor in self.monitors.values()]
        results = await asyncio.gather(*tasks)

        connected_count = sum(results)
        logger.info(f"Connected to {connected_count}/{len(self.hosts)} hosts")

        if connected_count == 0:
            logger.error("No hosts available - daemon cannot function")
            return False

        return True

    async def monitor_loop(self):
        """Main monitoring loop"""
        logger.info(f"Starting monitoring loop (interval: {self.config.polling_interval}s)")

        while self.running:
            try:
                # Collect host metrics
                for hostname, monitor in self.monitors.items():
                    if monitor.connected:
                        metrics = await monitor.get_metrics()
                        if metrics:
                            # Store in time series
                            point = Point(
                                time=datetime.fromtimestamp(metrics.timestamp),
                                measurement=f"host.{hostname}",
                                fields={
                                    'cpu_percent': metrics.cpu_percent,
                                    'memory_total_mb': metrics.memory_total_mb,
                                    'memory_used_mb': metrics.memory_used_mb,
                                    'memory_free_mb': metrics.memory_free_mb,
                                    'iowait': metrics.iowait
                                }
                            )
                            self.db.insert(point)
                            self.latest_host_metrics[hostname] = metrics
                            self.host_metrics_history[hostname].append(metrics)

                # Collect process metrics
                processes_to_remove = []
                for key, proc_info in self.processes.items():
                    monitor = self.monitors.get(proc_info.host)
                    if monitor and monitor.connected:
                        proc_metrics = await monitor.get_process_metrics(proc_info.pid)
                        if proc_metrics:
                            # Store process metrics
                            point = Point(
                                time=datetime.fromtimestamp(proc_metrics['timestamp']),
                                measurement=f"app.{proc_info.app}",
                                fields={
                                    'cpu_percent': proc_metrics['cpu_percent'],
                                    'memory_percent': proc_metrics['memory_percent'],
                                    'memory_mb': proc_metrics['memory_mb']
                                }
                            )
                            self.db.insert(point)

                            memory_mb = proc_metrics.get('memory_mb')
                            if memory_mb is not None:
                                try:
                                    value = float(memory_mb)
                                except (TypeError, ValueError):
                                    value = None
                                if value is not None and value > 0:
                                    self.app_memory_history[proc_info.app].append(value)
                        else:
                            # Process ended
                            logger.info(f"Process {proc_info.app} (PID {proc_info.pid}) on {proc_info.host} ended")
                            processes_to_remove.append(key)

                # Clean up ended processes
                for key in processes_to_remove:
                    del self.processes[key]

            except Exception as e:
                logger.error(f"Error in monitoring loop: {e}")

            await asyncio.sleep(self.config.polling_interval)

    def get_app_historical_memory(self, app: str) -> Optional[float]:
        """Get historical average memory usage for an app"""
        history = self.app_memory_history.get(app)
        if not history:
            return None

        values = [value for value in list(history) if value > 0]
        if not values:
            return None

        return sum(values) / len(values)

    def _build_host_graphs(self, host: str, history: List[ResourceMetrics]) -> List[str]:
        if not history:
            return []

        timestamps = [datetime.fromtimestamp(m.timestamp) for m in history]
        x_values = [ts.strftime('%Y-%m-%d %H:%M:%S') for ts in timestamps]

        metric_extractors = [
            ("CPU Usage (%)", lambda m: m.cpu_percent, '%'),
            ("Memory Used (GB)", lambda m: m.memory_used_mb / 1024, 'GB'),
            ("Memory Free (GB)", lambda m: m.memory_free_mb / 1024, 'GB'),
            ("I/O Wait (%)", lambda m: m.iowait, '%'),
        ]

        graphs = []
        for title, extractor, unit in metric_extractors:
            values = [float(extractor(m)) for m in history]
            fig = go.Figure()
            fig.add_trace(
                go.Scatter(
                    x=x_values,
                    y=values,
                    mode='lines',
                    name=title,
                )
            )
            fig.update_layout(
                title=title,
                xaxis_title='Time',
                yaxis_title=unit,
                height=300,
                margin=dict(l=40, r=20, t=50, b=40)
            )
            graphs.append(plot(fig, include_plotlyjs=False, output_type='div'))

        return graphs

    def render_dashboard_html(self) -> str:
        plotly_js = self._get_plotly_js()
        host_sections = []
        for host in sorted(self.host_metrics_history.keys()):
            history = list(self.host_metrics_history.get(host, []))
            if not history:
                continue

            graphs = self._build_host_graphs(host, history)
            if not graphs:
                continue

            graphs_markup = '\n'.join(graphs)
            host_sections.append(
                f"<section><h2>{html.escape(host)}</h2>"
                f"<div class=\"charts\">{graphs_markup}</div></section>"
            )

        if not host_sections:
            host_sections.append("<p>No metrics collected yet. Leave the daemon running for data.</p>")

        plotly_script_tag = f"<script>{plotly_js}</script>"

        dashboard = f"""
<!DOCTYPE html>
<html lang=\"en\">
<head>
    <meta charset=\"utf-8\" />
    <title>Beowulf Metrics</title>
    {plotly_script_tag}
    <style>
        body {{
            font-family: Arial, sans-serif;
            margin: 0;
            padding: 0 2rem 2rem;
            background: #0f172a;
            color: #f8fafc;
        }}
        header {{
            padding: 1.5rem 0;
        }}
        h1 {{
            margin: 0;
            font-size: 1.8rem;
        }}
        section {{
            margin-bottom: 2rem;
            background: #1e293b;
            padding: 1rem;
            border-radius: 8px;
            box-shadow: 0 4px 10px rgba(0,0,0,0.3);
        }}
        h2 {{
            margin-top: 0;
        }}
        .charts {{
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(320px, 1fr));
            gap: 1rem;
        }}
        a {{
            color: #38bdf8;
        }}
    </style>
</head>
<body>
    <header>
        <h1>Beowulf Host Metrics</h1>
        <p>Generated at {datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S UTC')}</p>
    </header>
    {''.join(host_sections)}
</body>
</html>
"""

        return dashboard

    def _get_plotly_js(self) -> str:
        if self._plotly_js_cache is None:
            self._plotly_js_cache = get_plotlyjs()
        return self._plotly_js_cache

    def allocate_host(self, app: str) -> tuple[str, str]:
        """Allocate a host for the given app"""
        # Check for sticky configuration
        if app in self.config.sticky_apps:
            sticky_host = self.config.sticky_apps[app]
            if sticky_host in self.monitors and self.monitors[sticky_host].connected:
                logger.info(f"Using sticky host {sticky_host} for {app}")
                return sticky_host, f"sticky configuration"

        # Get historical memory usage for this app
        historical_memory = self.get_app_historical_memory(app)

        if historical_memory:
            logger.info(f"Historical memory for {app}: {historical_memory:.2f} MB")

        # Get current metrics for all hosts
        best_host = None
        best_score = float('-inf')
        best_reason = ""

        for hostname, monitor in self.monitors.items():
            if not monitor.connected:
                continue

            metrics = self.latest_host_metrics.get(hostname)
            if not metrics:
                continue

            memory_free_mb = metrics.memory_free_mb
            iowait = metrics.iowait
            cpu_percent = metrics.cpu_percent

            # Calculate score
            score = memory_free_mb

            # If we have historical data, check if this host can handle it
            if historical_memory and memory_free_mb < historical_memory:
                # Not enough memory
                continue

            # Penalize high iowait (reduce score by percentage)
            if iowait > 10:
                score *= (1 - (iowait / 100))

            # Penalize high CPU
            if cpu_percent > 80:
                score *= 0.5

            if score > best_score:
                best_score = score
                best_host = hostname

                reasons = []
                if iowait < 5:
                    reasons.append("low iowait")
                if memory_free_mb > 4000:
                    reasons.append("high available memory")
                if cpu_percent < 50:
                    reasons.append("low CPU usage")

                if not reasons:
                    reasons.append("best available resources")

                best_reason = ", ".join(reasons)

        if not best_host:
            # Fallback: pick any connected host
            for hostname, monitor in self.monitors.items():
                if monitor.connected:
                    best_host = hostname
                    best_reason = "fallback (only available host)"
                    break

        if not best_host:
            raise RuntimeError("No available hosts")

        logger.info(f"Allocated {app} to {best_host}: {best_reason}")
        return best_host, best_reason

    async def handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        """Handle client connection"""
        try:
            data = await reader.read(4096)
            if not data:
                return

            request = json.loads(data.decode())
            cmd = request.get('cmd')

            if cmd == 'allocate':
                app = request.get('app', 'unknown')
                try:
                    host, reason = self.allocate_host(app)
                    response = {
                        'host': host,
                        'reason': reason
                    }
                except Exception as e:
                    response = {
                        'error': str(e)
                    }

                writer.write(json.dumps(response).encode())
                await writer.drain()

            elif cmd == 'report':
                app = request.get('app')
                pid = request.get('pid')
                host = request.get('host')

                if app and pid and host:
                    key = f"{host}:{pid}"
                    self.processes[key] = ProcessInfo(
                        app=app,
                        pid=pid,
                        host=host,
                        start_time=time.time()
                    )
                    logger.info(f"Registered process: {app} PID {pid} on {host}")

                    response = {'status': 'ok'}
                else:
                    response = {'error': 'missing fields'}

                writer.write(json.dumps(response).encode())
                await writer.drain()

            else:
                response = {'error': f'unknown command: {cmd}'}
                writer.write(json.dumps(response).encode())
                await writer.drain()

        except Exception as e:
            logger.error(f"Error handling client: {e}")

        finally:
            writer.close()
            await writer.wait_closed()

    async def start_server(self):
        """Start Unix socket server"""
        # Remove old socket if exists
        if self.socket_path.exists():
            self.socket_path.unlink()

        server = await asyncio.start_unix_server(
            self.handle_client,
            path=str(self.socket_path)
        )

        # Set socket permissions to owner only
        os.chmod(self.socket_path, stat.S_IRUSR | stat.S_IWUSR)

        logger.info(f"Socket server listening on {self.socket_path}")

        async with server:
            await server.serve_forever()

    async def start_http_server(self):
        """Start the optional HTTP metrics server."""
        if not self.enable_http:
            return

        try:
            self.http_server = MetricsHTTPServer(self, self.http_host, self.http_port)
            await self.http_server.start()
        except Exception as exc:
            logger.error(f"Failed to start metrics HTTP server: {exc}")
            self.http_server = None

    async def stop_http_server(self):
        if self.http_server:
            await self.http_server.stop()
            self.http_server = None

    async def run(self):
        """Run the daemon"""
        self.running = True

        # Connect to hosts
        if not await self.connect_hosts():
            return

        await self.start_http_server()

        # Start tasks
        server_task = asyncio.create_task(self.start_server())
        monitor_task = asyncio.create_task(self.monitor_loop())

        try:
            await asyncio.gather(server_task, monitor_task)
        except KeyboardInterrupt:
            logger.info("Shutting down...")
            self.running = False
        finally:
            await self.stop_http_server()
            if self.db:
                self.db.close()


def main():
    """Main entry point"""
    base_dir = Path.home() / ".beowulf"

    parser = argparse.ArgumentParser(description="Beowulf daemon")
    parser.add_argument(
        '--http-host',
        default='127.0.0.1',
        help='Interface for the metrics dashboard (default: 127.0.0.1)'
    )
    parser.add_argument(
        '--http-port',
        type=int,
        default=8080,
        help='Port for the metrics dashboard (default: 8080)'
    )
    parser.add_argument(
        '--disable-http',
        action='store_true',
        help='Disable the metrics dashboard'
    )

    args = parser.parse_args()

    try:
        daemon = Daemon(
            base_dir,
            http_host=args.http_host,
            http_port=args.http_port,
            enable_http=not args.disable_http
        )
        daemon.setup()
        asyncio.run(daemon.run())
    except KeyboardInterrupt:
        logger.info("Interrupted")
    except Exception as e:
        logger.error(f"Fatal error: {e}")
        sys.exit(1)


if __name__ == '__main__':
    main()
