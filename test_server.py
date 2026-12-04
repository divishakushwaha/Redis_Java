import os, shutil, signal, socket, subprocess, sys, tempfile, threading, time

OUT = os.path.abspath(sys.argv[1]) if len(sys.argv) > 1 else os.path.abspath("out")
MAIN = sys.argv[2] if len(sys.argv) > 2 else "redisclone.EchoServer"
PORT = 6380
passed = failed = 0

def check(name, cond, detail=""):
    global passed, failed
    if cond:
        passed += 1
        print(f"  PASS  {name}")
    else:
        failed += 1
        print(f"  FAIL  {name}  {detail}")

def start(workdir, *args):
    log = open(os.path.join(workdir, "server.log"), "a")
    p = subprocess.Popen(["java", "-cp", OUT, MAIN, *args],
                         cwd=workdir, stdout=log, stderr=subprocess.STDOUT)
    for _ in range(100):
        if p.poll() is not None:
            return p
        try:
            socket.create_connection(("localhost", PORT), timeout=0.2).close()
            return p
        except OSError:
            time.sleep(0.1)
    return p

def kill9(p):
    p.send_signal(signal.SIGKILL)
    p.wait()

def enc(*args):
    out = b"*%d\r\n" % len(args)
    for a in args:
        b = a if isinstance(a, bytes) else a.encode("utf-8")
        out += b"$%d\r\n" % len(b) + b + b"\r\n"
    return out

class Conn:
    def __init__(self):
        self.s = socket.create_connection(("localhost", PORT), timeout=3)
        self.buf = b""

    def _fill(self):
        d = self.s.recv(65536)
        if not d:
            raise EOFError
        self.buf += d

    def _line(self):
        while b"\r\n" not in self.buf:
            self._fill()
        line, self.buf = self.buf.split(b"\r\n", 1)
        return line

    def reply(self):
        line = self._line()
        t, rest = line[:1], line[1:]
        if t in (b"+", b"-"):
            return (t + rest).decode()
        if t == b":":
            return int(rest)
        if t == b"$":
            n = int(rest)
            if n == -1:
                return None
            while len(self.buf) < n + 2:
                self._fill()
            data, self.buf = self.buf[:n], self.buf[n + 2:]
            return data
        raise ValueError(line)

    def cmd(self, *args):
        self.s.sendall(enc(*args))
        return self.reply()

    def raw(self, data):
        self.s.sendall(data)

    def closed_by_server(self):
        self.s.settimeout(2)
        try:
            return self.s.recv(1) == b""
        except socket.timeout:
            return False

def aof(workdir):
    return open(os.path.join(workdir, "appendonly.aof"), "rb").read()

def fresh():
    d = tempfile.mkdtemp(prefix="redistest_")
    return d

print("\n[1] Basic commands and argument validation")
d = fresh()
p = start(d)
c = Conn()
check("PING", c.cmd("PING") == "+PONG")
check("PING with message", c.cmd("PING", "hi") == b"hi")
check("SET returns OK", c.cmd("SET", "a", "1") == "+OK")
check("GET returns value", c.cmd("GET", "a") == b"1")
check("GET missing is nil", c.cmd("GET", "nope") is None)
check("SET with no value -> arity error", str(c.cmd("SET", "a")).startswith("-ERR wrong number"))
check("SET with 4 args -> error, not a hang", str(c.cmd("SET", "a", "1", "EX")).startswith("-ERR"))
check("SET bad EX -> error", str(c.cmd("SET", "k", "v", "EX", "abc")).startswith("-ERR"))
check("SET EX 0 -> error", str(c.cmd("SET", "k", "v", "EX", "0")).startswith("-ERR"))
check("SET EX overflow -> error", str(c.cmd("SET", "k", "v", "EX", "9223372036854775807")).startswith("-ERR"))
check("SET unknown option -> syntax error", c.cmd("SET", "k", "v", "ZZ", "5") == "-ERR syntax error")
check("unknown command -> error", str(c.cmd("NOPE")).startswith("-ERR unknown command"))
check("EXISTS", c.cmd("EXISTS", "a") == 1)
check("EXISTS counts duplicates like real Redis", c.cmd("EXISTS", "a", "a") == 2)
check("GET arity", str(c.cmd("GET")).startswith("-ERR wrong number"))

print("\n[2] Expiry")
check("SET EX 100", c.cmd("SET", "s", "x", "EX", "100") == "+OK")
ttl = c.cmd("TTL", "s")
check("TTL close to 100", 99 <= ttl <= 100, ttl)
check("plain SET clears the TTL", c.cmd("SET", "s", "y") == "+OK" and c.cmd("TTL", "s") == -1)
check("TTL missing key = -2", c.cmd("TTL", "ghost") == -2)
c.cmd("SET", "short", "v", "PX", "300")
time.sleep(0.6)
check("key gone after PX elapsed", c.cmd("GET", "short") is None and c.cmd("TTL", "short") == -2)

print("\n[3] UTF-8 / bytes-vs-characters (the 7b bug)")
for label, val in [("2-byte char", "é"), ("two 2-byte chars", "éé"), ("emoji (4 bytes)", "😀"),
                   ("mixed", "naïve café 😀 日本語")]:
    check(f"SET/GET {label}", c.cmd("SET", "u", val) == "+OK" and c.cmd("GET", "u") == val.encode("utf-8"))
check("value containing \\r\\n round-trips", c.cmd("SET", "nl", "a\r\nb") == "+OK" and c.cmd("GET", "nl") == b"a\r\nb")
check("connection still in sync afterwards", c.cmd("PING") == "+PONG")
c.cmd("SET", "u", "naïve café 😀 日本語")

print("\n[4] DEL semantics and what reaches the log")
c.cmd("SET", "d1", "1"); c.cmd("SET", "d2", "2")
size_before = len(aof(d))
check("DEL of missing key -> 0", c.cmd("DEL", "missing") == 0)
check("DEL of missing key writes NOTHING to the AOF", len(aof(d)) == size_before)
check("DEL d1 d2 missing -> 2", c.cmd("DEL", "d1", "d2", "missing") == 2)
c.cmd("SET", "dd", "1")
check("DEL dd dd counts the key once", c.cmd("DEL", "dd", "dd") == 1)
check("DEL with no keys -> error", str(c.cmd("DEL")).startswith("-ERR wrong number"))
check("GET/PING/errors are never logged", b"PING" not in aof(d) and b"GET" not in aof(d) and b"NOPE" not in aof(d))
check("EX is logged as absolute PXAT, never as EX", b"PXAT" in aof(d) and b"\r\nEX\r\n" not in aof(d))

print("\n[5] Malformed input")
c2 = Conn()
c2.raw(b"*abc\r\n")
check("garbage header -> protocol error reply", c2.reply().startswith("-ERR Protocol error"))
check("...then server hangs up", c2.closed_by_server())
c3 = Conn()
c3.raw(b"*1\r\n$3\r\nabcXY")
check("bad value terminator -> protocol error", c3.reply().startswith("-ERR Protocol error"))
c4 = Conn()
c4.raw(b"*2\r\n$3\r\nGET\r\n$5\r\nab")
c4.s.close()
time.sleep(0.2)
check("server survived all of that", c.cmd("PING") == "+PONG")
c5 = Conn()
c5.raw(b"PING\n")
check("inline command (like typing into nc)", c5.reply() == "+PONG")
c5.raw(b"SET inl 7\r\n")
check("inline SET", c5.reply() == "+OK" and c.cmd("GET", "inl") == b"7")
c6 = Conn()
c6.raw(enc("FOO\r\n+HACK"))
resp = c6.s.recv(4096)
check("response injection blocked (single reply line)", resp.count(b"\r\n") == 1, resp)

print("\n[6] Concurrency: 20 clients x 100 SETs")
def worker(i):
    cc = Conn()
    for j in range(100):
        cc.cmd("SET", f"t{i}_{j}", f"v{i}_{j}")
ts = [threading.Thread(target=worker, args=(i,)) for i in range(20)]
[t.start() for t in ts]; [t.join() for t in ts]
check("all 2000 writes visible", all(c.cmd("GET", f"t{i}_{j}") == f"v{i}_{j}".encode() for i in (0, 9, 19) for j in (0, 50, 99)))

print("\n[7] Crash recovery: kill -9, restart, data must come back")
c.cmd("SET", "city", "delhi")
c.cmd("SET", "ttlkey", "alive", "EX", "100")
c.cmd("SET", "dead", "x", "PX", "200")
time.sleep(0.5)
size_at_kill = len(aof(d))
kill9(p)
check("server is really dead", subprocess.run(["bash", "-c", f"</dev/tcp/localhost/{PORT}"], capture_output=True).returncode != 0)
p = start(d)
c = Conn()
check("GET city after crash", c.cmd("GET", "city") == b"delhi")
check("UTF-8 value after crash", c.cmd("GET", "u") == "naïve café 😀 日本語".encode("utf-8"))
check("value with CRLF after crash", c.cmd("GET", "nl") == b"a\r\nb")
check("TTL key restored with ~correct remaining time", 90 <= c.cmd("TTL", "ttlkey") <= 100)
check("key that expired while server was down stays dead", c.cmd("GET", "dead") is None)
check("deleted keys stay deleted", c.cmd("GET", "d1") is None and c.cmd("GET", "d2") is None)
check("all 2000 concurrent writes recovered", all(c.cmd("GET", f"t{i}_{j}") == f"v{i}_{j}".encode() for i in range(20) for j in range(0, 100, 7)))
check("restarting does NOT grow the log (replay doesn't re-log)", len(aof(d)) == size_at_kill, (len(aof(d)), size_at_kill))

print("\n[8] Torn tail: crash in the middle of writing a command")
good = aof(d)
kill9(p)
with open(os.path.join(d, "appendonly.aof"), "ab") as f:
    f.write(b"*3\r\n$3\r\nSET\r\n$4\r\ntorn\r\n$9\r\nhalf-writ")
p = start(d)
c = Conn()
check("server starts despite torn tail", c.cmd("PING") == "+PONG")
check("complete commands before the tear survive", c.cmd("GET", "city") == b"delhi")
check("half-written command was NOT applied", c.cmd("GET", "torn") is None)
check("file was cut back to the last good command", aof(d) == good, (len(aof(d)), len(good)))
c.cmd("SET", "after", "tear")
kill9(p)
p = start(d)
c = Conn()
check("write made after recovery survives the next restart", c.cmd("GET", "after") == b"tear")
check("...and so did the old data", c.cmd("GET", "city") == b"delhi")

print("\n[9] Corruption in the MIDDLE of the file: must refuse to start")
kill9(p)
data = aof(d)
with open(os.path.join(d, "appendonly.aof"), "wb") as f:
    f.write(data[:20] + b"*abc\r\n" + data[20:])
p = start(d)
p.wait(timeout=5)
check("server exits with code 1", p.returncode == 1, p.returncode)
check("...and explains why", "corrupt" in open(os.path.join(d, "server.log")).read())

print("\n[10] fsync policies all work (and a rough speed comparison)")
for mode in ("always", "everysec", "no"):
    dd = fresh()
    pp = start(dd, mode)
    cc = Conn()
    t0 = time.time()
    for i in range(1000):
        cc.cmd("SET", f"k{i}", "v")
    dt = time.time() - t0
    check(f"policy '{mode}': 1000 SETs ok ({1000/dt:,.0f} ops/s)", cc.cmd("GET", "k999") == b"v")
    kill9(pp)
    pp = start(dd, mode)
    cc = Conn()
    check(f"policy '{mode}': data survives kill -9", cc.cmd("GET", "k999") == b"v")
    kill9(pp)
    shutil.rmtree(dd, ignore_errors=True)

for proc in (p,):
    try: kill9(proc)
    except Exception: pass
shutil.rmtree(d, ignore_errors=True)
print(f"\n==== {passed} passed, {failed} failed ====")
sys.exit(1 if failed else 0)
