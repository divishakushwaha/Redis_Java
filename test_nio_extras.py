import os, shutil, signal, socket, struct, subprocess, sys, tempfile, time

OUT = os.path.abspath(sys.argv[1]) if len(sys.argv) > 1 else os.path.abspath("out")
MAIN = sys.argv[2] if len(sys.argv) > 2 else "redisclone.NioServer"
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
    p = subprocess.Popen(["java", "-cp", OUT, MAIN, *args], cwd=workdir, stdout=log, stderr=subprocess.STDOUT)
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
    def __init__(self, timeout=5):
        self.s = socket.create_connection(("localhost", PORT), timeout=timeout)
        self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = b""

    def _fill(self):
        d = self.s.recv(1 << 20)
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
        if t == b"*":
            return [self.reply() for _ in range(int(rest))]
        raise ValueError(line)

    def raw(self, data):
        self.s.sendall(data)

    def cmd(self, *args):
        self.raw(enc(*args))
        return self.reply()

    def nothing_pending(self, wait=0.3):
        if self.buf:
            return False
        self.s.settimeout(wait)
        try:
            self.s.recv(1)
            return False
        except socket.timeout:
            return True
        finally:
            self.s.settimeout(5)


def aof_size(d):
    return os.path.getsize(os.path.join(d, "appendonly.aof"))


d = tempfile.mkdtemp(prefix="niotest_")
p = start(d)
c = Conn()

print("\n[A] Pipelining: many commands in ONE packet")
c.raw(enc("SET", "p1", "1") + enc("SET", "p2", "2") + enc("GET", "p1") + enc("GET", "p2") + enc("PING"))
check("5 pipelined commands -> 5 replies in order",
      [c.reply() for _ in range(5)] == ["+OK", "+OK", b"1", b"2", "+PONG"])
batch = b"".join(enc("SET", f"pipe{i}", str(i)) for i in range(20000))
c.raw(batch)
check("20,000 pipelined SETs all answered", all(c.reply() == "+OK" for _ in range(20000)))
check("...and the last one is stored", c.cmd("GET", "pipe19999") == b"19999")

print("\n[B] A command split across packets (TCP is a byte stream)")
msg = enc("SET", "split", "héllo 😀 wörld")
for i in range(len(msg)):
    c.raw(msg[i:i + 1])
    if i % 4 == 0:
        time.sleep(0.002)
check("command sent ONE BYTE at a time still works", c.reply() == "+OK")
check("...and the UTF-8 value is intact", c.cmd("GET", "split") == "héllo 😀 wörld".encode("utf-8"))
c.raw(enc("SET", "half", "value")[:12])
time.sleep(0.3)
check("half a command produces no reply (server waits)", c.nothing_pending(0.3))
c.raw(enc("SET", "half", "value")[12:])
check("...the rest arrives and it completes", c.reply() == "+OK" and c.cmd("GET", "half") == b"value")

print("\n[C] Large values (partial reads AND partial writes)")
big = b"x" * 5_000_000
check("SET 5 MB value", c.cmd("SET", "big", big) == "+OK")
check("GET 5 MB value comes back intact", c.cmd("GET", "big") == big)

print("\n[D] A reader that stops reading must not freeze the server")
c.cmd("SET", "mb", b"y" * 1_000_000)
slow = Conn(timeout=20)
slow.raw(b"".join(enc("GET", "mb") for _ in range(30)))
time.sleep(0.8)
other = Conn()
t0 = time.time()
pong = other.cmd("PING")
latency = time.time() - t0
check(f"other client served during the stall (PING took {latency * 1000:.0f} ms)", pong == "+PONG" and latency < 0.5)
replies = [slow.reply() for _ in range(30)]
check("stalled client then receives all 30 x 1 MB replies intact", all(r == b"y" * 1_000_000 for r in replies))
other.s.close()
slow.s.close()

print("\n[E] Connection resets must not kill the loop")
for _ in range(20):
    s = socket.create_connection(("localhost", PORT))
    s.sendall(b"*3\r\n$3\r\nSET")
    s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    s.close()
time.sleep(0.3)
check("server alive after 20 hard resets", c.cmd("PING") == "+PONG")

print("\n[F] Many connections, constant threads")
conns = [Conn() for _ in range(300)]
check("300 clients each get a reply", all(x.cmd("PING") == "+PONG" for x in conns))
threads = int([l for l in open(f"/proc/{p.pid}/status") if l.startswith("Threads")][0].split()[1])
check(f"server uses {threads} threads for 300 clients (thread-per-client would need 300+)", threads < 30)
for x in conns:
    x.s.close()
time.sleep(0.3)

print("\n[G] Pub/Sub")
size_before = aof_size(d)
sub1, sub2, pub = Conn(), Conn(), Conn()
check("SUBSCRIBE reply format", sub1.cmd("SUBSCRIBE", "news") == [b"subscribe", b"news", 1])
sub2.raw(enc("SUBSCRIBE", "news", "sports"))
check("multi-channel SUBSCRIBE: one reply per channel, counts rise",
      [sub2.reply(), sub2.reply()] == [[b"subscribe", b"news", 1], [b"subscribe", b"sports", 2]])
check("PUBLISH returns receiver count", pub.cmd("PUBLISH", "news", "hello") == 2)
check("subscriber 1 receives the message", sub1.reply() == [b"message", b"news", b"hello"])
check("subscriber 2 receives the message", sub2.reply() == [b"message", b"news", b"hello"])
check("PUBLISH to a channel with one subscriber -> 1", pub.cmd("PUBLISH", "sports", "goal") == 1)
check("only that subscriber gets it", sub2.reply() == [b"message", b"sports", b"goal"] and sub1.nothing_pending())
check("PUBLISH to an empty channel -> 0", pub.cmd("PUBLISH", "ghost", "x") == 0)
text = "héllo 😀 日本語"
pub.cmd("PUBLISH", "news", text)
check("UTF-8 message delivered with byte-correct lengths", sub1.reply() == [b"message", b"news", text.encode("utf-8")])
sub2.reply()

check("subscribed client cannot run GET", str(sub1.cmd("GET", "k")).startswith("-ERR Can't execute 'get'"))
check("subscribed PING returns [pong, '']", sub1.cmd("PING") == [b"pong", b""])
check("subscribed PING with argument", sub1.cmd("PING", "x") == [b"pong", b"x"])
check("SUBSCRIBE with no channel -> error", str(pub.cmd("SUBSCRIBE")).startswith("-ERR wrong number"))
check("PUBLISH arity", str(pub.cmd("PUBLISH", "onlychannel")).startswith("-ERR wrong number"))

check("UNSUBSCRIBE one channel", sub2.cmd("UNSUBSCRIBE", "news") == [b"unsubscribe", b"news", 1])
check("count drops to the remaining subscribers", pub.cmd("PUBLISH", "news", "again") == 1)
check("unsubscribed client gets nothing more", sub1.reply() == [b"message", b"news", b"again"] and sub2.nothing_pending())
check("UNSUBSCRIBE with no args leaves all channels", sub1.cmd("UNSUBSCRIBE") == [b"unsubscribe", b"news", 0])
check("client is back in normal mode afterwards", sub1.cmd("GET", "p1") == b"1")
check("UNSUBSCRIBE when subscribed to nothing", pub.cmd("UNSUBSCRIBE") == [b"unsubscribe", None, 0])

sub3 = Conn()
sub3.cmd("SUBSCRIBE", "temp")
check("subscriber counted", pub.cmd("PUBLISH", "temp", "x") == 1)
sub3.s.close()
time.sleep(0.3)
check("disconnected subscriber is cleaned up (no ghosts)", pub.cmd("PUBLISH", "temp", "x") == 0)

sub4 = Conn()
sub4.cmd("SUBSCRIBE", "seq")
pub.raw(b"".join(enc("PUBLISH", "seq", str(i)) for i in range(1000)))
check("1000 pipelined PUBLISHes all report 1 receiver", all(pub.reply() == 1 for _ in range(1000)))
got = [sub4.reply() for _ in range(1000)]
check("subscriber receives all 1000 in order", got == [[b"message", b"seq", str(i).encode()] for i in range(1000)])
check("pub/sub traffic is never written to the AOF", aof_size(d) == size_before)

print("\n[H] Output limit: a subscriber that never reads gets cut off")
stuck = Conn(timeout=15)
stuck.cmd("SUBSCRIBE", "firehose")
payload = "z" * 1_000_000
for _ in range(100):
    pub.cmd("PUBLISH", "firehose", payload)
check("server still answers everyone", pub.cmd("PING") == "+PONG")
closed = False
stuck.s.settimeout(10)
try:
    while True:
        if not stuck.s.recv(1 << 20):
            closed = True
            break
except (ConnectionResetError, BrokenPipeError):
    closed = True
except socket.timeout:
    closed = False
check("the stuck subscriber was disconnected by the server", closed)
check("...and its channel is cleaned up", pub.cmd("PUBLISH", "firehose", "x") == 0)

print("\n[I] QUIT")
q = Conn()
check("QUIT replies OK", q.cmd("QUIT") == "+OK")
q.s.settimeout(2)
try:
    check("...and the server closes the connection", q.s.recv(1) == b"")
except ConnectionResetError:
    check("...and the server closes the connection", True)

kill9(p)
shutil.rmtree(d, ignore_errors=True)
print(f"\n==== {passed} passed, {failed} failed ====")
sys.exit(1 if failed else 0)
