#!/usr/bin/env python3
"""
beowulf - Client for launching GUI applications via waypipe on remote hosts
"""

import argparse
import json
import os
import re
import signal
import socket
import subprocess
import sys
from pathlib import Path
from typing import Optional


class BeowulfClient:
    """Client for communicating with beowulfd and launching applications"""

    def __init__(self, base_dir: Path):
        self.base_dir = base_dir
        self.socket_path = base_dir / "run" / "daemon"

    def connect_to_daemon(self) -> Optional[socket.socket]:
        """Connect to the beowulfd daemon"""
        if not self.socket_path.exists():
            return None

        try:
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.connect(str(self.socket_path))
            return sock
        except Exception as e:
            print(f"Error connecting to daemon: {e}", file=sys.stderr)
            return None

    def request_allocation(self, app: str) -> Optional[tuple[str, str]]:
        """Request host allocation from daemon"""
        sock = self.connect_to_daemon()
        if not sock:
            return None

        try:
            # Send allocation request
            request = {
                'cmd': 'allocate',
                'app': app
            }
            sock.sendall(json.dumps(request).encode())

            # Receive response
            data = sock.recv(4096)
            response = json.loads(data.decode())

            if 'error' in response:
                print(f"Daemon error: {response['error']}", file=sys.stderr)
                return None

            host = response.get('host')
            reason = response.get('reason', 'unknown')

            return host, reason

        except Exception as e:
            print(f"Error communicating with daemon: {e}", file=sys.stderr)
            return None
        finally:
            sock.close()

    def report_process(self, app: str, host: str, pid: int) -> bool:
        """Report launched process to daemon"""
        sock = self.connect_to_daemon()
        if not sock:
            return False

        try:
            request = {
                'cmd': 'report',
                'app': app,
                'host': host,
                'pid': pid
            }
            sock.sendall(json.dumps(request).encode())

            data = sock.recv(4096)
            response = json.loads(data.decode())

            return response.get('status') == 'ok'

        except Exception as e:
            print(f"Error reporting process: {e}", file=sys.stderr)
            return False
        finally:
            sock.close()

    def extract_app_name(self, command: str) -> str:
        """Extract application name from command"""
        # Get the first token (the executable)
        parts = command.split()
        if not parts:
            return "unknown"

        app = parts[0]

        # Remove path components
        app = os.path.basename(app)

        # Remove file extensions if present
        app = app.split('.')[0]

        return app

    def launch_via_waypipe(self, host: str, command: str) -> Optional[subprocess.Popen]:
        """Launch application via waypipe on the specified host"""
        try:
            # Build waypipe command
            waypipe_cmd = [
                'waypipe',
                'ssh',
                host,
                command
            ]

            print(f"Launching: {' '.join(waypipe_cmd)}", file=sys.stderr)

            # Launch process
            process = subprocess.Popen(
                waypipe_cmd,
                stdout=sys.stdout,
                stderr=sys.stderr
            )

            return process

        except Exception as e:
            print(f"Error launching via waypipe: {e}", file=sys.stderr)
            return None

    def get_remote_pid(self, host: str, command: str) -> Optional[int]:
        """Get the PID of the remote process"""
        try:
            # Extract the executable name for searching
            app = self.extract_app_name(command)

            # Use pgrep to find the most recent process matching the app name
            # This is a heuristic - we look for the newest process with this name
            ssh_cmd = [
                'ssh',
                host,
                f'pgrep -n {app}'
            ]

            result = subprocess.run(
                ssh_cmd,
                capture_output=True,
                text=True,
                timeout=5
            )

            if result.returncode == 0:
                pid = int(result.stdout.strip())
                return pid
            else:
                print(f"Warning: Could not determine remote PID", file=sys.stderr)
                return None

        except Exception as e:
            print(f"Error getting remote PID: {e}", file=sys.stderr)
            return None


def main():
    """Main entry point"""
    parser = argparse.ArgumentParser(
        description='Launch GUI applications on remote hosts via waypipe'
    )
    parser.add_argument(
        'command',
        help='Command to execute (e.g., "firefox https://example.com")'
    )
    parser.add_argument(
        '--dry-run',
        action='store_true',
        help='Show which host would be selected without launching'
    )

    args = parser.parse_args()

    # Initialize client
    base_dir = Path.home() / ".beowulf"
    client = BeowulfClient(base_dir)

    # Extract app name
    app = client.extract_app_name(args.command)

    # Request allocation from daemon
    allocation = client.request_allocation(app)

    if not allocation:
        print("Error: beowulfd daemon is not running", file=sys.stderr)
        print("Please start the daemon with: beowulfd", file=sys.stderr)
        sys.exit(1)

    host, reason = allocation
    print(f"Allocated to {host}: {reason}", file=sys.stderr)

    # If dry-run, exit now
    if args.dry_run:
        print(f"Would launch '{args.command}' on {host}")
        sys.exit(0)

    # Launch via waypipe
    process = client.launch_via_waypipe(host, args.command)

    if not process:
        print("Error: Failed to launch application", file=sys.stderr)
        sys.exit(1)

    # Try to get remote PID (best effort)
    # Wait a moment for the process to start
    import time
    time.sleep(1)

    remote_pid = client.get_remote_pid(host, args.command)

    if remote_pid:
        # Report to daemon
        if client.report_process(app, host, remote_pid):
            print(f"Reported PID {remote_pid} to daemon", file=sys.stderr)
        else:
            print(f"Warning: Could not report PID to daemon", file=sys.stderr)
    else:
        print(f"Warning: Could not determine remote PID", file=sys.stderr)

    # Set up signal handlers to forward signals to child
    def signal_handler(signum, frame):
        if process and process.poll() is None:
            process.send_signal(signum)

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    # Wait for process to complete (blocks for lifetime of app)
    try:
        returncode = process.wait()
        sys.exit(returncode)
    except KeyboardInterrupt:
        # Process was interrupted, wait for it to finish
        process.wait()
        sys.exit(130)


if __name__ == '__main__':
    main()
