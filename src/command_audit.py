"""Join controller commands, acknowledgements and responses in completion order."""
import csv
from collections import Counter

from dataset import require

COMMAND = 't worker seq op id rid f mode charge busy held retiring preparing load reason access_us'.split()
ACK = 't worker seq op id rid rc pid begin created task start boot end guest cpu hash memory'.split()
PREVIOUS = dict(R='CIK', L='K', B='K', K='CRILB', I='K', D='CKRILB')


def transactions(out, plan, receipts):
    """Buffer only commands not yet acknowledged. Different instances can finish out of order."""
    pending, live = {}, {}
    counts = {i: Counter() for i in range(1, plan['workers']+1)}
    seqs = [0] * (plan['workers']+1)
    limit = plan['gb'] * 10**9
    last_send = last_ack = started = responses = 0
    with (out/'commands.csv').open(newline='') as c, (out/'events.csv').open(newline='') as a, \
            (out/'responses.csv').open(newline='') as r:
        sends, events, replies = csv.reader(c), csv.reader(a), csv.reader(r)
        require(next(sends, None) == COMMAND and next(events, None) == ACK, 'bad command or ACK header')
        require(next(replies, [])[:3] == ['rid', 'input', 'f'], 'missing response header')
        for event in events:
            require(len(event) == len(ACK), 'incomplete acknowledgement')
            at, worker, number = map(int, event[:3])
            key = worker, number
            require(worker in counts and at >= last_ack and event[6] == '0', 'failed or out-of-order ACK')
            last_ack = at
            while key not in pending:
                line = next(sends, None)
                if line is None or len(line) != len(COMMAND):
                    raise ValueError('missing command for ACK '+str(key))
                sent, w, seq = map(int, line[:3])
                op = line[3]
                slot, rid, fid = map(int, line[4:7])
                charge, busy, held, retiring, preparing, load = map(int, line[8:14])
                if not (w in counts and seq == seqs[w]+1 and last_send <= sent <= at and
                        0 < charge <= limit and min(busy, held, retiring, preparing, load) >= 0 and
                        busy+held+retiring <= limit and op in ('C','I','R','K','D','L','B')):
                    raise ValueError(f'unexpected command or reservation on worker {w} at sequence {seq}')
                if op == 'C':
                    started += 1
                    require(slot == started and slot not in live, 'repeated or missing instance ID')
                    pid = 0
                else:
                    prior = live.get(slot)
                    if not (prior and prior[0] in PREVIOUS[op] and prior[1] == w and prior[2] <= sent):
                        raise ValueError(f'unexpected transition to {op} for instance {slot}')
                    pid = prior[3]
                last_send = sent
                live[slot] = None
                pending[w,seq] = sent, op, slot, rid, fid, pid
                seqs[w] = seq
                counts[w][op] += 1
            sent, op, slot, rid, fid, known = pending.pop(key)
            pid = int(event[7])
            if not (event[3] == op and int(event[4]) == slot and int(event[5]) == rid
                    and pid > 0 and (not known or pid == known) and at >= sent):
                raise ValueError('ACK does not match command '+str(key))
            if op == 'R':
                row = next(replies, None)
                if not (row and len(row) == 22 and int(row[0]) == rid and int(row[2]) == fid
                        and tuple(map(int, row[10:15])) == (sent, at, worker, slot, pid)
                        and row[19:22] == event[14:17]):
                    raise ValueError(f'wrong execution receipt for request {rid}')
                responses += 1
            if op == 'D':
                del live[slot]
            else:
                live[slot] = op, worker, at, pid
        require(not live and not pending and next(sends, None) is None and next(replies, None) is None
                and responses == plan['requests'], 'incomplete commands, responses or final deletion')
    for i, ops in counts.items():
        require(dict(ops, STOP=1) == receipts[i]['ops'], f'worker {i} command totals differ')
    return dict(commands=sum(seqs), instances=started, requests=responses)
