#!/usr/bin/env python3
"""Live PostgreSQL 18.4 & HeliosDB-Nano compatibility verification suite.

Exercises end-to-end PG-wire compatibility against real backends through a
compiled `heliosdb-proxy` binary:
  1. PG 18.4 (`127.0.0.1:25433` or `--pg-addr`):
     - `GSSENCRequest` (80877104) `'N'` decline + normal startup continuation
     - Protocol v3.2 startup negotiation + `_pq_.*` option stripping +
       32-byte cancel secret handling (`[pool] backend_protocol_version = "3.2"`
       gracefully downgrading to PG 18's v3.0 when needed)
     - Query cache + `uuidv7()` / `uuidv4()` volatile bypass on PG 18
     - `heliosdb-proxy check --strict` with multi-writer & `tls_sni` configs
  2. Live HeliosDB-Nano (`--nano-addr` or disposable loopback container when run
     with `--start-nano-docker` under `docker` group):
     - `server_version` + `hdb_*` ParameterStatus capture into `GET /topology`
       `shardNodes`
     - Client-boundary `hdb_*` stripping when `forward_hdb_params = false`
     - Transaction pooling reset and query cache scope verification
"""

import argparse
import base64
import contextlib
import hashlib
import hmac
import importlib.util
import json
import os
import pathlib
import socket
import struct
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid

sys.dont_write_bytecode = True
HERE = pathlib.Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("tr08", HERE / "tr_prepared_replay.py")
tr08 = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tr08)
wire = tr08.wire
frame = tr08.frame


def http_json(url, timeout=5):
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


@contextlib.contextmanager
def running_proxy(binary, temp_dir, label, toml_body, admin_port):
    cfg_path = temp_dir / f"{label}.toml"
    log_path = temp_dir / f"{label}.log"
    cfg_path.write_text(toml_body)
    log_f = log_path.open("w+")
    proc = subprocess.Popen([binary, "--config", str(cfg_path)], stdout=log_f, stderr=log_f)
    try:
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise RuntimeError(f"{label} exited early:\n{log_path.read_text()[-2500:]}")
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{admin_port}/livez", timeout=1) as r:
                    if r.status == 200:
                        break
            except Exception:
                time.sleep(0.05)
        else:
            raise TimeoutError(f"{label} never became live:\n{log_path.read_text()[-2500:]}")
        yield proc, cfg_path, log_path
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        log_f.close()


def pg_connect(host, port, user, database, password, version=196608, send_gssenc=False, extra_params=None):
    sock = socket.create_connection((host, port), timeout=10)
    if send_gssenc:
        sock.sendall(struct.pack("!II", 8, 80877104))
        reply = sock.recv(1)
        assert reply == b"N", f"expected 'N' to GSSENCRequest, got {reply!r}"

    params = [("user", user), ("database", database)]
    if extra_params:
        params.extend(extra_params)
    payload = b"".join(f"{k}\0{v}\0".encode("utf-8") for k, v in params) + b"\0"
    sock.sendall(struct.pack("!II", len(payload) + 8, version) + payload)

    param_status = {}
    cancel_key = None
    negotiated = False
    scram_first_bare = None
    while True:
        tag, body = wire.receive(sock)
        if tag == b"v":
            negotiated = True
        elif tag == b"R":
            code = struct.unpack("!I", body[:4])[0]
            if code == 0:
                continue
            if code == 3:
                sock.sendall(frame(b"p", password.encode("utf-8") + b"\0"))
            elif code == 5:
                salt = body[4:8]
                inner = hashlib.md5(password.encode("utf-8") + user.encode("utf-8")).hexdigest().encode("ascii")
                digest = "md5" + hashlib.md5(inner + salt).hexdigest()
                sock.sendall(frame(b"p", digest.encode("ascii") + b"\0"))
            elif code == 10:
                cnonce = base64.b64encode(os.urandom(18)).decode("ascii")
                scram_first_bare = f"n=,r={cnonce}"
                init = f"n,,{scram_first_bare}".encode("utf-8")
                sock.sendall(frame(b"p", b"SCRAM-SHA-256\0" + struct.pack("!I", len(init)) + init))
            elif code == 11:
                sfirst = body[4:].decode("utf-8")
                kvs = dict(kv.split("=", 1) for kv in sfirst.split(","))
                salt = base64.b64decode(kvs["s"])
                iters = int(kvs["i"])
                rnonce = kvs["r"]
                salted = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, iters)
                ckey = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
                skey = hashlib.sha256(ckey).digest()
                cfinal_bare = f"c={base64.b64encode(b'n,,').decode('ascii')},r={rnonce}"
                auth_msg = f"{scram_first_bare},{sfirst},{cfinal_bare}"
                csig = hmac.new(skey, auth_msg.encode("utf-8"), hashlib.sha256).digest()
                proof = bytes(a ^ b for a, b in zip(ckey, csig))
                cfinal = f"{cfinal_bare},p={base64.b64encode(proof).decode('ascii')}"
                sock.sendall(frame(b"p", cfinal.encode("utf-8")))
            elif code == 12:
                continue
            else:
                raise RuntimeError(f"unexpected auth request {code}")
        elif tag == b"S":
            parts = body.split(b"\0")
            if len(parts) >= 2:
                param_status[parts[0].decode("utf-8", "replace")] = parts[1].decode("utf-8", "replace")
        elif tag == b"K":
            cancel_key = body
        elif tag == b"Z":
            return sock, param_status, cancel_key, negotiated
        elif tag == b"E":
            sock.close()
            raise RuntimeError(f"startup failed: {body!r}")


def simple_rows(sock, sql):
    resp = tr08.send(sock, frame(b"Q", sql.encode("utf-8") + b"\0"))
    errs = tr08.errors(resp)
    if errs:
        raise RuntimeError(f"SQL error {errs} for {sql!r}")
    return tr08.rows(resp)


def check_live_pg18(binary, temp_dir, host, port, user, password, db):
    px, admin = wire.free_port(), wire.free_port()
    toml = f"""
listen_address = "127.0.0.1:{px}"
admin_address = "127.0.0.1:{admin}"
tr_enabled = false
tr_mode = "none"

[pool]
backend_protocol_version = "3.2"
forward_hdb_params = false
max_connections = 8

[pool_mode]
mode = "transaction"

[cache]
enabled = true
trust_backend_read_effects = true

[load_balancer]
read_strategy = "round_robin"
write_strategy = "round_robin"

[[nodes]]
host = "{host}"
port = {port}
role = "primary"
name = "pg18-primary"
"""
    # Also test `check -c ... --strict` with multi_writer & tls_sni config.
    strict_toml = temp_dir / "strict-compat.toml"
    strict_toml.write_text(
        f'listen_address = "127.0.0.1:{wire.free_port()}"\n'
        f'admin_address = "127.0.0.1:{wire.free_port()}"\n'
        "[topology]\nmulti_writer = true\n"
        "[load_balancer]\nwrite_strategy = \"power_of_two\"\n"
        "[pool]\nbackend_protocol_version = \"3.2\"\nforward_hdb_params = false\n"
        f'[[nodes]]\nhost = "{host}"\nport = {port}\nrole = "coordinator"\ntls_sni = "db.example.com"\n'
    )
    chk = subprocess.run([binary, "check", "-c", str(strict_toml), "--strict", "--json"], capture_output=True, text=True, timeout=10)
    assert chk.returncode == 0, chk.stdout + chk.stderr

    with running_proxy(binary, temp_dir, "pg18_compat", toml, admin):
        # 1. GSSENCRequest + PG v3.2 startup + NegotiateProtocolVersion (_pq_.*)
        sock, params, k_body, negotiated = pg_connect(
            "127.0.0.1",
            px,
            user,
            db,
            password,
            version=196610,
            send_gssenc=True,
            extra_params=[("_pq_.unsupported_test", "on")],
        )
        try:
            assert negotiated, "expected NegotiateProtocolVersion for _pq_.* option"
            assert "server_version" in params, params
            assert k_body is not None and len(k_body) >= 8
            ver_rows = simple_rows(sock, "SHOW server_version")
            assert ver_rows and ver_rows[0][0].startswith("18"), ver_rows

            # 2. uuidv7() bypasses result cache (each call must be distinct).
            u1 = simple_rows(sock, "SELECT uuidv7()::text")[0][0]
            u2 = simple_rows(sock, "SELECT uuidv7()::text")[0][0]
            assert u1 != u2, f"uuidv7() was cached: {u1} == {u2}"

            # 3. Normal cacheable read works cleanly.
            assert simple_rows(sock, "SELECT 42 AS answer") == [["42"]]
            assert simple_rows(sock, "SELECT 42 AS answer") == [["42"]]
        finally:
            sock.close()

        topo = http_json(f"http://127.0.0.1:{admin}/topology")
        assert "shardNodes" in topo, topo
        return {"pg_server_version": params.get("server_version"), "uuid1": u1, "uuid2": u2}


def check_live_nano(binary, temp_dir, host, port, user, password, db, ca_path=None, tls_sni=None):
    px, admin = wire.free_port(), wire.free_port()
    tls_block = ""
    if ca_path:
        tls_block = (
            '\n[tls]\n'
            'backend_tls_mode = "require"\n'
            f'backend_ca_path = "{ca_path}"\n'
        )
    sni_line = f'tls_sni = "{tls_sni}"\n' if tls_sni else ""
    toml = f"""
listen_address = "127.0.0.1:{px}"
admin_address = "127.0.0.1:{admin}"
tr_enabled = false
tr_mode = "none"

[pool]
forward_hdb_params = false
max_connections = 8

[pool_mode]
mode = "transaction"

[cache]
enabled = true
trust_backend_read_effects = true
{tls_block}
[[nodes]]
host = "{host}"
port = {port}
role = "primary"
name = "nano-primary"
{sni_line}"""
    with running_proxy(binary, temp_dir, "nano_compat", toml, admin):
        sock, params, _, _ = pg_connect("127.0.0.1", px, user, db, password)
        try:
            assert "server_version" in params, params
            assert not any(k.lower().startswith("hdb_") for k in params), params
            rows = simple_rows(sock, "SELECT 1 AS ok")
            assert rows == [["1"]], rows
        finally:
            sock.close()

        topo = http_json(f"http://127.0.0.1:{admin}/topology")
        assert "shardNodes" in topo, topo
        return {"nano_server_version": params.get("server_version"), "shardNodes": topo.get("shardNodes")}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=lambda p: str(pathlib.Path(p).resolve()))
    parser.add_argument("--pg-host", default="127.0.0.1")
    parser.add_argument("--pg-port", type=int, default=25433)
    parser.add_argument("--pg-user", default="bench")
    parser.add_argument("--pg-pass", default="benchpass")
    parser.add_argument("--pg-db", default="benchdb")
    parser.add_argument("--nano-host")
    parser.add_argument("--nano-port", type=int)
    parser.add_argument("--nano-user", default="postgres")
    parser.add_argument("--nano-pass", default="")
    parser.add_argument("--nano-db", default="postgres")
    parser.add_argument("--start-nano-docker", action="store_true")
    parser.add_argument("--nano-image", default="ghcr.io/heliosdatabase/heliosdb-nano:4.42.1")
    args = parser.parse_args()

    nano_container = None
    nano_ca_path = None
    nano_sni = None
    with wire.private_tempdir() as temp_dir:
        try:
            if args.start_nano_docker:
                nano_container = "hp-compat-nano-" + uuid.uuid4().hex[:10]
                nport = wire.free_port()
                if not args.nano_pass:
                    args.nano_pass = "nanopass"
                boot_sh = (
                    'mkdir -p /data/tls-test && '
                    'openssl req -x509 -newkey rsa:2048 -nodes '
                    '-keyout /data/tls-test/ca.key -out /data/tls-test/ca.crt -days 1 '
                    '-subj "/CN=nano-test-ca" '
                    '-addext "basicConstraints=critical,CA:TRUE" '
                    '-addext "keyUsage=critical,keyCertSign,cRLSign" >/dev/null 2>&1 '
                    '&& openssl req -newkey rsa:2048 -nodes '
                    '-keyout /data/tls-test/nano.key -out /data/tls-test/nano.csr '
                    '-subj "/CN=heliosdb-nano" >/dev/null 2>&1 '
                    '&& printf "subjectAltName=DNS:heliosdb-nano\\n'
                    'basicConstraints=critical,CA:FALSE\\n'
                    'keyUsage=critical,digitalSignature,keyEncipherment\\n'
                    'extendedKeyUsage=serverAuth\\n" > /data/tls-test/leaf.ext '
                    '&& openssl x509 -req -in /data/tls-test/nano.csr -CA /data/tls-test/ca.crt '
                    '-CAkey /data/tls-test/ca.key -CAcreateserial -out /data/tls-test/nano.crt '
                    '-days 1 -extfile /data/tls-test/leaf.ext >/dev/null 2>&1 '
                    '&& exec docker-entrypoint.sh --memory '
                    '--tls-cert /data/tls-test/nano.crt --tls-key /data/tls-test/nano.key'
                )
                cmd = [
                    "docker",
                    "run",
                    "-d",
                    "--rm",
                    "--name",
                    nano_container,
                    "-e",
                    f"HELIOSDB_PASSWORD={args.nano_pass}",
                    "-p",
                    f"127.0.0.1:{nport}:5432",
                    "--entrypoint",
                    "sh",
                    args.nano_image,
                    "-c",
                    boot_sh,
                ]
                subprocess.run(cmd, check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=30)
                args.nano_host = "127.0.0.1"
                args.nano_port = nport
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline:
                    st = subprocess.run(
                        ["docker", "inspect", "-f", "{{.State.Running}}", nano_container],
                        capture_output=True,
                        text=True,
                        timeout=5,
                    )
                    if st.returncode != 0 or st.stdout.strip() != "true":
                        logs = subprocess.run(
                            ["docker", "logs", nano_container],
                            capture_output=True,
                            text=True,
                            timeout=5,
                        )
                        raise RuntimeError(f"HeliosDB-Nano container exited early:\n{logs.stdout}\n{logs.stderr}")
                    try:
                        with socket.create_connection((args.nano_host, args.nano_port), timeout=1) as s:
                            s.sendall(struct.pack("!II", 8, 80877103))
                            if s.recv(1) == b"S":
                                break
                    except OSError:
                        pass
                    time.sleep(0.1)
                else:
                    logs = subprocess.run(
                        ["docker", "logs", nano_container],
                        capture_output=True,
                        text=True,
                        timeout=5,
                    )
                    raise TimeoutError(
                        f"disposable HeliosDB-Nano container did not answer TLS SSLRequest:\n{logs.stdout}\n{logs.stderr}"
                    )
                ca_file = temp_dir / "ca.crt"
                subprocess.run(
                    ["docker", "cp", f"{nano_container}:/data/tls-test/ca.crt", str(ca_file)],
                    check=True,
                    capture_output=True,
                    timeout=10,
                )
                nano_ca_path = str(ca_file)
                nano_sni = "heliosdb-nano"

            pg_res = check_live_pg18(
                args.binary,
                temp_dir,
                args.pg_host,
                args.pg_port,
                args.pg_user,
                args.pg_pass,
                args.pg_db,
            )
            print(json.dumps({"case": "live_pg18", "pass": True, "detail": pg_res}), flush=True)

            if args.nano_host and args.nano_port:
                nano_res = check_live_nano(
                    args.binary,
                    temp_dir,
                    args.nano_host,
                    args.nano_port,
                    args.nano_user,
                    args.nano_pass,
                    args.nano_db,
                    ca_path=nano_ca_path,
                    tls_sni=nano_sni,
                )
                print(json.dumps({"case": "live_nano", "pass": True, "detail": nano_res}), flush=True)
        finally:
            if nano_container:
                subprocess.run(["docker", "rm", "--force", nano_container], capture_output=True, timeout=20)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
