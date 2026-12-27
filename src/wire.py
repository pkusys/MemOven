"""Canonical msg-proto frames. One command partition and one reply partition per worker."""
import json
import re
import time

FORMAT = 'msg-proto'


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def encode(obj):
    return json.dumps(obj, sort_keys=True, separators=(',', ':'), allow_nan=False).encode('ascii')


def decode(data):
    check(isinstance(data, bytes) and len(data) <= 4096, 'invalid frame size')
    obj = json.loads(data.decode('ascii'))
    check(isinstance(obj, dict) and encode(obj) == data, 'noncanonical frame')
    return obj


def identity(line, ack):
    fields = line.split()
    check(' '.join(fields) == line, 'noncanonical payload')
    if not ack and len(fields) == 2 and fields[1] == 'STOP':
        return int(fields[0]), 'STOP', 0, 0
    check(len(fields) == (16 if ack else 21) and fields[1] in list('CIRLBKD'), 'payload shape')
    for i, x in enumerate(fields):
        if i != 1:
            check(str(int(x)) == x and -(1<<63) <= int(x) < (1<<64), 'invalid number')
    return int(fields[0]), fields[1], int(fields[2]), int(fields[3])


def parse(data, run, worker, ack):
    d = decode(data)
    keys = 'worker seq id rid generation sent_ns deadline_ns'
    if ack:
        keys += ' received_ns started_ns finished_ns'
    check(set(d) == set(keys.split()) | {'line','op','run','v'} and
          all(type(d[k]) is int and 0 <= d[k] < (1<<63) for k in keys.split()), 'schema')
    check(d['v'] == FORMAT and d['worker'] == worker and 1 <= worker <= 16 and
          d['run'] == run and re.fullmatch('[a-zA-Z0-9_-]{1,64}', run), 'wrong version or route')
    seq, op, box, gen = (d[k] for k in ('seq','op','id','generation'))
    check(seq > 0 and 0 < d['deadline_ns'] - d['sent_ns'] <= 300_000_000_000, 'seq or ttl')
    if op == 'STOP':
        check(box == gen == d['rid'] == 0 and d['line'] == ('END' if ack else f'{seq} STOP'), 'stop')
    else:
        check(box > 0 and (gen == seq if op == 'C' else 0 < gen < seq), 'generation')
        check(identity(d['line'], ack) == (seq, op, box, d['rid']), 'payload mismatch')
    if ack:
        check(d['received_ns'] <= d['started_ns'] <= d['finished_ns'], 'worker clock')
    return d


def parse_command(data, run, worker):
    return parse(data, run, worker, False)


def parse_reply(data, run, worker):
    return parse(data, run, worker, True)


def command(run, worker, line, generation, ttl_ms=60000):
    seq, op, box, rid = identity(line, False)
    now = time.time_ns()
    data = encode(dict(v=FORMAT, run=run, worker=worker, seq=seq, op=op, id=box, rid=rid,
                       generation=generation, sent_ns=now, deadline_ns=now+ttl_ms*1000000, line=line))
    parse_command(data, run, worker)
    return data


def reply(cmd, line, received_ns, started_ns, finished_ns):
    data = encode(dict(cmd, line=line, received_ns=received_ns,
                       started_ns=started_ns, finished_ns=finished_ns))
    parse_reply(data, cmd['run'], cmd['worker'])
    return data


def validate_reply(cmd, ack):
    check(all(ack[k] == v for k, v in cmd.items() if k != 'line'), 'conflicting reply')
    check(max(time.time_ns(), ack['finished_ns']) <= cmd['deadline_ns'], 'late reply')
