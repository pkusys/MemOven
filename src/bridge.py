"""One Controller channel. The socket peer is the spawning C++ process."""
from collections import OrderedDict, Counter
import json
import os
from pathlib import Path
import resource
import select
import socket
import sys
import time

import wire

WINDOW = 1024
RECENT = 8192


class Channel:
    """Match by sequence and creation generation, not by reply arrival order."""

    def __init__(self, run, worker, output):
        self.run = run
        self.worker = worker
        self.output = output
        self.last = self.max_id = 0
        self.stopping = False
        self.live = {}           # id -> create sequence
        self.busy = set()        # one in flight per instance
        self.pending = {}        # seq -> command
        self.recent = OrderedDict()
        self.producing = set()
        self.issued = Counter()
        self.confirmed = Counter()
        self.duplicates = 0

    def record(self, event, seq, **extra):
        row = dict(event=event, seq=seq, worker=self.worker, run=self.run,
                   time_ns=time.time_ns(), inflight=len(self.pending), **extra)
        self.output.write(json.dumps(row, separators=(',', ':')) + '\n')

    def issue(self, line):
        if self.stopping or len(self.pending) >= WINDOW:
            raise ValueError('command outside active window')
        seq = self.last + 1
        if line == 'STOP':
            if self.pending or self.live:
                raise ValueError('STOP with unfinished work')
            generation = 0
            line = f'{seq} STOP'
            self.stopping = True
        else:
            serial, op, ident, *_ = line.split()
            box = int(ident)
            if int(serial) != seq or box in self.busy:
                raise ValueError('out of order or overlapping command')
            if op == 'C':
                if box <= self.max_id:
                    raise ValueError('instance reused')
                self.max_id = box
                self.live[box] = seq
            if box not in self.live:
                raise ValueError('missing creation')
            generation = self.live[box]
            self.busy.add(box)
        data = wire.command(self.run, self.worker, line, generation)
        cmd = wire.parse_command(data, self.run, self.worker)
        self.issued[cmd['op']] += 1
        self.pending[seq] = cmd
        self.last = seq
        self.producing.add(seq)
        self.record('send', seq, cmd=cmd)
        return str(seq).encode(), data

    def delivered(self, error, msg):
        if error is not None:
            raise RuntimeError(f'Kafka production failed: {error}')
        seq = int(msg.key())
        self.producing.remove(seq)
        self.record('produced', seq, offset=msg.offset())

    def receive(self, key, data, offset):
        ack = wire.parse_reply(data, self.run, self.worker)
        seq = ack['seq']
        if key != str(seq).encode():
            raise ValueError('reply key mismatch')
        if seq not in self.pending:
            if self.recent.get(seq) != ack:
                raise ValueError('unknown or conflicting ACK')
            self.duplicates += 1
            self.record('duplicate', seq, offset=offset)
            return None
        cmd = self.pending[seq]
        wire.validate_reply(cmd, ack)
        self.confirmed[cmd['op']] += 1
        del self.pending[seq]
        self.recent[seq] = ack
        if len(self.recent) > RECENT:
            self.recent.popitem(last=False)
        if cmd['op'] != 'STOP':
            self.busy.remove(cmd['id'])
            if cmd['op'] == 'D':
                del self.live[cmd['id']]
        self.record('ack', seq, ack=ack, offset=offset)
        return ack['line']

    def resource_record(self):
        if not self.stopping or self.pending or self.producing or self.live:
            raise ValueError('resource report before drain')
        if self.issued != self.confirmed or self.duplicates:
            raise ValueError('duplicate or missing Kafka acknowledgement')
        Path(f'acks-{self.worker}.json').write_text(json.dumps(dict(
            run=self.run, worker=self.worker, commands=self.last, ops=self.confirmed,
            duplicates=self.duplicates), sort_keys=True) + '\n')
        usage=resource.getrusage(resource.RUSAGE_SELF)
        self.record('resources',self.last,user_us=round(usage.ru_utime*1e6),
                    system_us=round(usage.ru_stime*1e6),max_rss_bytes=usage.ru_maxrss*1024)

    def check_deadline(self):
        if self.pending:
            # Fixed TTL, generated in sequence order.
            first = next(iter(self.pending.values()))
            if time.time_ns() > first['deadline_ns']:
                raise TimeoutError(f"no timely reply for {first['seq']}")


def pump(peer, channel, consumer, producer, topic):
    """Bound socket reads, service both Kafka queues even under backpressure."""
    peer.settimeout(10)
    peer.sendall(f'KAFKA 1 {channel.run} {channel.worker}\n'.encode())
    buf = bytearray()
    while True:
        producer.poll(0)
        channel.check_deadline()
        for message in consumer.consume(num_messages=64, timeout=0):
            if message.error():
                raise RuntimeError(str(message.error()))
            line = channel.receive(message.key(), message.value(), message.offset())
            if line is None:
                continue
            if line == 'END':
                if producer.flush(10) or channel.producing or not channel.stopping:
                    raise RuntimeError('unconfirmed Kafka production')
                peer.sendall(b'END\n')
                return
            peer.sendall((line + '\n').encode('ascii'))

        full = len(channel.pending) >= WINDOW or len(channel.producing) >= WINDOW
        if full or channel.stopping:
            time.sleep(.001)
            continue
        if b'\n' not in buf:
            if not select.select([peer], [], [], .001 if channel.pending else .01)[0]:
                continue
            chunk = peer.recv(4096)
            if not chunk:
                raise EOFError('controller closed without STOP')
            buf.extend(chunk)
            if len(buf) > 8192:
                raise ValueError('oversize socket frame')
        for _ in range(64):
            end = buf.find(b'\n')
            if end < 0:
                break
            key, data = channel.issue(buf[:end].decode('ascii'))
            del buf[:end + 1]
            producer.produce(topic, data, key=key, partition=0, on_delivery=channel.delivered)
            if channel.stopping or len(channel.pending) >= WINDOW or len(channel.producing) >= WINDOW:
                break


def main(root, run, worker):
    # C++ log files can be inherited on exec. Do not keep them open.
    os.closerange(4, resource.getrlimit(resource.RLIMIT_NOFILE)[0])
    import broker
    from confluent_kafka import Consumer, TopicPartition

    pc, cc, commands, replies = broker.clients(root, run, worker, 'controller')
    with socket.socket(fileno=3) as peer, open(f'bridge-{worker}.jsonl', 'x', buffering=1) as out:
        channel = Channel(run, worker, out)
        consumer = Consumer(cc)
        try:
            for name in (commands, replies):
                if consumer.get_watermark_offsets(TopicPartition(name, 0), timeout=15) != (0, 0):
                    raise RuntimeError('refusing previously used channel ' + name)
            consumer.assign([TopicPartition(replies, 0, 0)])
            pump(peer, channel, consumer, broker.connected_producer(pc), commands)
        except Exception as ex:
            channel.record('error', channel.last, error=str(ex))
            raise
        finally:
            consumer.close()
        channel.resource_record()


if __name__ == '__main__':
    main(Path(sys.argv[1]), sys.argv[2], int(sys.argv[3]))
