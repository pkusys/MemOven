"""One bounded, statically assigned Kafka consumer and Python Invoker per worker."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import fcntl
import json
import os
from pathlib import Path
import signal
import sqlite3
import time

import broker
from invoker import Runtime
import wire
from wire import check

WINDOW = 256
MAX_PENDING_WRITES = 512


class Journal:
    """Write intent before submitting work and persist the entire reply before publish."""

    def __init__(self, root, route):
        self.lock = (root/'worker.lock').open('a')
        self.db = None
        try:
            fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            path = root/'commands.sqlite3'
            fresh = not path.exists()
            self.db = sqlite3.connect(path, timeout=2)
            self.db.execute('PRAGMA journal_mode=WAL')
            self.db.execute('PRAGMA synchronous=FULL')
            self.db.execute('PRAGMA cache_size=-8192')
            if fresh:
                with self.db:
                    self.db.execute('CREATE TABLE instance(route TEXT PRIMARY KEY)')
                    self.db.execute('INSERT INTO instance VALUES(?)', (route,))
                    self.db.execute('''CREATE TABLE commands(
                        seq INTEGER PRIMARY KEY, frame BLOB NOT NULL,
                        command_offset INTEGER NOT NULL, received_ns INTEGER NOT NULL,
                        reply BLOB, delivered_offset INTEGER)''')
                    self.db.execute('CREATE TABLE live(id INTEGER PRIMARY KEY, generation INTEGER)')
            check(self.db.execute('PRAGMA quick_check').fetchall() == [('ok',)], 'corrupt journal')
            check(self.db.execute('SELECT route FROM instance').fetchall() == [(route,)],
                  'wrong worker journal')
            count, self.last, unfinished = self.db.execute(
                'SELECT count(*),coalesce(max(seq),0),count(*)-count(reply) FROM commands').fetchone()
            check(count == self.last and unfinished == 0, 'unresolved execution, refusing replay')
            check(self.db.execute('SELECT count(*) FROM live').fetchone() == (0,),
                  'previous Guest liveness unknown, refusing replay')
            check(fresh, 'previous execution history, require fresh run and empty topics')
        except BaseException:
            self.close()
            raise

    def lookup(self, seq, frame):
        check(seq > 0, 'invalid sequence')
        if seq > self.last:
            check(seq == self.last + 1, 'sequence gap')
            return False, None
        saved = self.db.execute('SELECT frame,reply FROM commands WHERE seq=?',(seq,)).fetchone()
        check(saved and saved[0] == frame, 'conflicting duplicate')
        return True, saved[1]

    def accept(self, seq, frame, offset, received):
        check(seq == self.last + 1, 'intent out of order')
        with self.db:
            self.db.execute('INSERT INTO commands VALUES(?,?,?,?,NULL,NULL)',
                            (seq,frame,offset,received))
        self.last = seq

    def complete(self, cmd, reply):
        seq, op = cmd['seq'], cmd['op']
        with self.db:
            updated = self.db.execute('UPDATE commands SET reply=? WHERE seq=? AND reply IS NULL',
                                      (reply,seq))
            check(updated.rowcount == 1, 'completion without intent')
            if op == 'C':
                self.db.execute('INSERT INTO live VALUES(?,?)',(cmd['id'],seq))
            if op == 'D':
                removed = self.db.execute('DELETE FROM live WHERE id=? AND generation=?',
                                           (cmd['id'],cmd['generation']))
                check(removed.rowcount == 1, 'missing creation for deletion')

    def delivered(self, seq, offset):
        with self.db:
            row = self.db.execute('UPDATE commands SET delivered_offset=? WHERE seq=? AND reply IS NOT NULL',
                                  (offset,seq))
            check(row.rowcount == 1, 'delivery without completion')

    def close(self):
        if self.db is not None:
            self.db.close()
        self.lock.close()


class Worker:
    def __init__(self, root, run, worker, runtime, journal, events, parallelism):
        self.root, self.run, self.worker = root, run, worker
        self.runtime, self.journal, self.events = runtime, journal, events
        self.pool = ThreadPoolExecutor(max_workers=parallelism,thread_name_prefix='guest')
        self.running, self.live = {}, {}
        self.busy, self.sending = set(), set()
        self.next_offset = 0
        self.max_id = 0
        self.stopping = False
        self.last_sample = 0
        self.ops = Counter()
        self.duplicates = 0

    def record(self, event, seq=0, **info):
        print(json.dumps(dict(run=self.run,worker=self.worker,event=event,seq=seq,
                              time_ns=time.time_ns(),active=len(self.running),
                              publishing=len(self.sending),**info),separators=(',',':')),file=self.events)

    def delivered(self, error, msg):
        check(error is None, 'reply production failed: '+str(error))
        seq = int(msg.key())
        self.journal.delivered(seq,msg.offset())
        self.sending.remove(seq)
        self.record('published',seq,offset=msg.offset())

    def publish(self, producer, replies, seq, reply, replay=False):
        if seq in self.sending:
            check(replay,'duplicate publish')
            return
        self.sending.add(seq)
        self.record('publish',seq,replay=replay)
        producer.produce(replies,reply,key=str(seq).encode(),partition=0,on_delivery=self.delivered)

    def execute(self, cmd, received_ns):
        started = time.time_ns()
        check(started <= cmd['deadline_ns'],'expired in Invoker queue')
        if cmd['op'] == 'STOP':
            self.runtime.drain()
            line = 'END'
        else:
            line = self.runtime.execute(cmd['line'])
        return wire.reply(cmd,line,received_ns,started,time.time_ns())

    def receive(self, key, frame, offset, producer, replies):
        received = time.time_ns()
        cmd = wire.parse_command(frame,self.run,self.worker)
        seq, op, box = cmd['seq'],cmd['op'],cmd['id']
        check(key == str(seq).encode() and offset == self.next_offset, 'key or offset gap')
        self.next_offset += 1
        duplicate, reply = self.journal.lookup(seq,frame)
        if duplicate:
            self.duplicates += 1
            self.record('duplicate',seq,offset=offset,complete=reply is not None)
            if reply is None:
                check(seq in self.running, 'unknown duplicate outcome')
            else:
                self.publish(producer,replies,seq,reply,replay=True)
            return
        check(not self.stopping and len(self.running) < WINDOW, 'worker window')
        check(cmd['sent_ns'] <= received+1_000_000_000 and received <= cmd['deadline_ns'],
              'expired command or excessive clock skew')
        if op == 'STOP':
            check(not self.running and not self.live and not self.busy, 'early STOP')
            self.stopping = True
        else:
            check(box not in self.busy, 'overlapping instance')
            if op == 'C':
                check(box > self.max_id, 'instance reuse')
                self.max_id = box
                self.live[box] = seq
            check(self.live.get(box) == cmd['generation'], 'wrong instance generation')
            self.busy.add(box)
        self.ops[op] += 1
        self.journal.accept(seq,frame,offset,received)
        self.record('receive',seq,offset=offset,received_ns=received)
        self.running[seq] = (cmd,self.pool.submit(self.execute,cmd,received))

    def complete(self, producer, replies):
        for seq,(cmd,future) in list(self.running.items()):
            check(time.time_ns() <= cmd['deadline_ns'], 'deadline crossed before reply')
            if not future.done() or len(self.sending) >= MAX_PENDING_WRITES:
                continue
            reply = future.result()
            ack = wire.parse_reply(reply,self.run,self.worker)
            wire.validate_reply(cmd,ack)
            self.journal.complete(cmd,reply)
            del self.running[seq]
            if cmd['op'] != 'STOP':
                self.busy.remove(cmd['id'])
                if cmd['op'] == 'D':
                    del self.live[cmd['id']]
            self.record('complete',seq,started_ns=ack['started_ns'],finished_ns=ack['finished_ns'])
            self.publish(producer,replies,seq,reply)

    def serve(self, configs, seconds):
        from confluent_kafka import Consumer, TopicPartition
        pc,cc,commands,replies = configs
        producer = broker.connected_producer(pc)
        part = TopicPartition(commands,0)
        deadline = time.monotonic()+seconds
        consumer = Consumer(cc)
        try:
            check(consumer.get_watermark_offsets(part,timeout=15)==(0,0),
                  'refusing previously used command topic')
            check(consumer.get_watermark_offsets(TopicPartition(replies,0),timeout=15)==(0,0),
                  'refusing previously used reply topic')
            consumer.assign([TopicPartition(commands,0,0)])
            self.record('ready',partition=0,offset=0)
            # A controller must wait for this marker before opening all routes.
            broker.save(self.root/'ready.json',dict(run=self.run,worker=self.worker,
                                                   route=commands,mode=self.runtime.mode))
            print('MEMOVEN_READY',self.run,self.worker,flush=True)
            while time.monotonic()<deadline:
                check(not self.runtime.failed, 'Invoker failure')
                producer.poll(0)
                self.complete(producer,replies)
                if self.stopping and not self.running:
                    check(not producer.flush(15) and not self.sending, 'unconfirmed replies')
                    # This includes the acknowledged STOP. No unconfirmed
                    # intents or live instances may survive a normal exit.
                    n, replies, delivered = self.journal.db.execute(
                        'SELECT count(*),count(reply),count(delivered_offset) FROM commands').fetchone()
                    live = self.journal.db.execute('SELECT count(*) FROM live').fetchone()[0]
                    check(n == replies == delivered == self.next_offset == self.journal.last
                          and not live and not self.duplicates, 'journal did not drain exactly once')
                    rt = self.runtime
                    broker.save(self.root/'audit.json', dict(
                        run=self.run, worker=self.worker, status='drained', commands=n,
                        replies=replies, delivered=delivered, duplicates=self.duplicates,
                        live=live, ops=self.ops, memory_max=rt.capacity << 20, peak_bytes=rt.peak,
                        cpus=sorted(rt.mask), prep=sorted(rt.prep), cpu_max=[5000, 10000],
                        nominal_limit=rt.nominal_limit,nominal_peak=rt.nominal_peak,nominal_end=rt.nominal_used,
                        reserved_peak_mib=rt.peak_reserved,
                        phases=[[f,stage,b,*q] for (f,stage,b),q in sorted(rt.phase.items())],
                        mode=rt.mode, reserved_mib=rt.used))
                    self.record('drained',self.journal.last)
                    print('MEMOVEN_DRAINED',self.run,self.worker,flush=True)
                    return
                if self.stopping or len(self.running)>=WINDOW or len(self.sending)>=MAX_PENDING_WRITES:
                    time.sleep(.001)
                    continue
                now = time.monotonic()
                if now - self.last_sample >= 1:
                    low,high = consumer.get_watermark_offsets(part,timeout=5,cached=True)
                    self.record('queue',self.journal.last,offset=self.next_offset,low=low,high=high,
                                lag=max(0,high-self.next_offset) if high >= 0 else None)
                    self.last_sample = now
                msg = consumer.poll(.001 if self.running or self.sending else .01)
                if msg is None:
                    continue
                check(not msg.error() and msg.topic()==commands and msg.partition()==0,
                      'consumer error: '+str(msg.error()))
                self.receive(msg.key(),msg.value(),msg.offset(),producer,replies)
            raise TimeoutError('worker run limit exceeded')
        finally:
            consumer.close()

    def close(self):
        self.pool.shutdown(wait=True,cancel_futures=True)
        self.runtime.close()


def run(root, auth, run, worker, guest, helper, capacity, nominal, parallelism, seconds):
    root = root.resolve()
    check(1 <= parallelism <= 64 and 1 <= seconds <= 172800, 'worker bounds')
    root.mkdir(parents=True,exist_ok=True,mode=0o700)
    configs = broker.clients(auth,run,worker,'worker')
    journal = Journal(root,configs[2])
    try:
        with (root/'worker.jsonl').open('x',buffering=1) as events:
            runtime = Runtime(root,worker,guest,helper,capacity,nominal)
            service = Worker(root,run,worker,runtime,journal,events,parallelism)
            try:
                service.serve(configs,seconds)
            except BaseException as exc:
                service.record('failure',journal.last,error=repr(exc))
                raise
            finally:
                service.close()
    finally:
        journal.close()


def interrupted(signum, frame):
    raise InterruptedError(f'worker signal {signum}')


if __name__=='__main__':
    os.umask(0o077)
    signal.signal(signal.SIGTERM,interrupted)
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('root',type=Path)
    p.add_argument('--auth',type=Path,required=True)
    p.add_argument('--run',required=True)
    p.add_argument('--worker',type=int,required=True)
    p.add_argument('--guest',type=Path,required=True)
    p.add_argument('--helper',type=Path,required=True)
    p.add_argument('--capacity',type=int,required=True)
    p.add_argument('--nominal',type=int,required=True)
    p.add_argument('--parallelism',type=int,default=16)
    p.add_argument('--seconds',type=int,required=True)
    run(**vars(p.parse_args()))
