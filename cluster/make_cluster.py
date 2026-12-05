"""Stand up a local ClickHouse cluster for fan-out tests: N shard servers on this machine, each with the
fastlogs tables as local tables plus Distributed tables on top, so the POC's SQL runs unchanged.

    python cluster/make_cluster.py <base-dir> <shards>      # needs `clickhouse` on PATH (official package)
    FASTLOGS_CLICKHOUSE_URL=http://127.0.0.1:8121 FASTLOGS_CLUSTER=logs_cluster python seed.py 1e8 30
    python cluster/make_cluster.py <base-dir> stop
    python cluster/make_cluster.py <base-dir> destroy       # stop, then delete every byte under <base-dir>

shards=1 gives a plain single server (no Distributed layer) for an apples-to-apples baseline; set
PORT_OFFSET=10 to run it next to a cluster (HTTP 8131 instead of 8121).
No replicas and no Keeper: this exercises query and insert fan-out across shards, not replication.
"""
import os
import re
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from engine import SCHEMA  # noqa: E402

base = Path(sys.argv[1]).resolve()
arg = sys.argv[2] if len(sys.argv) > 2 else "3"
CLUSTER = "logs_cluster"
OFF = int(os.environ.get("PORT_OFFSET", "0"))
HTTP, TCP, INTER = 8120 + OFF, 9000 + OFF, 9100 + OFF


def http(port, sql):
    return urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{port}/", sql.encode()), timeout=600).read().decode()


if arg in ("stop", "destroy"):
    pids = [p.read_text().strip() for p in base.glob("node*/server.pid")]
    for pid in pids:
        subprocess.run(["kill", pid], check=False)
    if arg == "stop":
        sys.exit(print("stopped"))
    for _ in range(120):                                  # wait for the servers to exit before removing their files
        if not any(subprocess.run(["kill", "-0", pid], capture_output=True).returncode == 0 for pid in pids):
            break
        time.sleep(1)
    else:
        sys.exit("servers did not stop within 2 minutes; nothing deleted")
    import shutil
    nodes = [d for d in base.iterdir()] if base.is_dir() else []
    if not nodes or any(not (d.is_dir() and d.name.startswith("node") and (d / "config.xml").exists()) for d in nodes):
        sys.exit(f"{base} does not look like a directory made by this script (expected only node*/ with config.xml); nothing deleted")
    size = sum(f.stat().st_size for f in base.rglob("*") if f.is_file())
    shutil.rmtree(base)
    sys.exit(print(f"stopped and deleted {base} ({size / 1e9:.1f} GB freed)"))

n = int(arg)
shards = "".join(f"<shard><replica><host>127.0.0.1</host><port>{TCP + i}</port></replica></shard>" for i in range(1, n + 1))
for i in range(1, n + 1):
    d = base / f"node{i}"
    for sub in ("data", "tmp", "user_files", "format_schemas", "log"):
        (d / sub).mkdir(parents=True, exist_ok=True)
    (d / "config.xml").write_text(f"""<clickhouse>
  <logger><level>warning</level><log>{d}/log/server.log</log><errorlog>{d}/log/error.log</errorlog></logger>
  <listen_host>127.0.0.1</listen_host>
  <http_port>{HTTP + i}</http_port><tcp_port>{TCP + i}</tcp_port><interserver_http_port>{INTER + i}</interserver_http_port>
  <path>{d}/data/</path><tmp_path>{d}/tmp/</tmp_path><user_files_path>{d}/user_files/</user_files_path>
  <format_schema_path>{d}/format_schemas/</format_schema_path>
  <users_config>users.xml</users_config><default_profile>default</default_profile><default_database>default</default_database>
  <max_server_memory_usage_to_ram_ratio>{0.6 / n:.2f}</max_server_memory_usage_to_ram_ratio>
  <remote_servers><{CLUSTER}>{shards}</{CLUSTER}></remote_servers>
</clickhouse>""")
    (d / "users.xml").write_text("""<clickhouse>
  <profiles><default><distributed_foreground_insert>1</distributed_foreground_insert></default></profiles>
  <users><default><password></password><networks><ip>127.0.0.1</ip><ip>::1</ip></networks>
    <profile>default</profile><quota>default</quota><access_management>1</access_management></default></users>
  <quotas><default/></quotas>
</clickhouse>""")
    if not (d / "server.pid").exists() or subprocess.run(["kill", "-0", (d / "server.pid").read_text().strip()], capture_output=True).returncode:
        subprocess.Popen(["clickhouse", "server", f"--config-file={d}/config.xml", f"--pid-file={d}/server.pid", "--daemon"], cwd=d)
for i in range(1, n + 1):
    for _ in range(60):
        try:
            http(HTTP + i, "SELECT 1")
            break
        except Exception:
            time.sleep(1)
    else:
        sys.exit(f"node{i} did not start; see {base}/node{i}/log/error.log")

tables = [re.search(r"CREATE TABLE IF NOT EXISTS (\w+)", d).group(1) for d in SCHEMA if "CREATE TABLE" in d]
for i in range(1, n + 1):
    for ddl in SCHEMA:
        if n > 1:   # local tables + local materialized views on every shard ...
            for t in tables:
                ddl = re.sub(rf"\b{t}\b(?!_mv)", f"{t}_local", ddl)
        http(HTTP + i, ddl)
    if n > 1:       # ... and Distributed tables under the original names, so queries fan out to all shards
        for t in tables:
            http(HTTP + i, f"CREATE TABLE IF NOT EXISTS {t} AS {t}_local ENGINE = Distributed({CLUSTER}, default, {t}_local, rand())")
print(f"{n} node(s) up, version {http(HTTP + 1, 'SELECT version()').strip()}; HTTP ports {HTTP + 1}..{HTTP + n}")
if n > 1:
    print(http(HTTP + 1, f"SELECT shard_num, host_address, port FROM system.clusters WHERE cluster = '{CLUSTER}' FORMAT TSV"))
    print(f"use: FASTLOGS_CLICKHOUSE_URL=http://127.0.0.1:{HTTP + 1} FASTLOGS_CLUSTER={CLUSTER}")
else:
    print(f"use: FASTLOGS_CLICKHOUSE_URL=http://127.0.0.1:{HTTP + 1}")
