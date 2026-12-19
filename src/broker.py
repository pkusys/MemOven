"""One private KRaft cluster per run, with mutually authenticated worker channels."""
import base64
import fcntl
import ipaddress
import json
import os
from pathlib import Path
import re
import secrets
import select
import signal
import ssl
import stat
import subprocess
import sys
import time

import deps

FORMAT = 'memoven-kraft-v1'
RUN = re.compile(r'[A-Za-z0-9_-]{1,64}')
CHILDREN = {}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def read(p):
    return json.loads(p.read_text())


def save(p, value):
    temp = p.with_suffix('.tmp')
    with temp.open('w') as f:
        json.dump(value, f, indent=2, sort_keys=True)
        f.write('\n')
        f.flush()
        os.fsync(f.fileno())
    temp.replace(p)


def record(root, event, **data):
    with (root/'events.jsonl').open('a') as out:
        print(json.dumps(dict(time_ns=time.time_ns(), event=event, **data), sort_keys=True), file=out)


def hostname(host):
    try:
        ip = ipaddress.IPv4Address(host)
    except ValueError:
        require(isinstance(host, str) and len(host) <= 253 and not host.replace('.', '').isdigit()
                and all(re.fullmatch(r'[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?', part)
                        for part in host.split('.')), 'expected DNS name or IPv4 address')
        return 'DNS:' + host
    require(not (ip.is_multicast or ip.is_unspecified), 'host must identify a concrete interface')
    return 'IP:' + str(ip)


def validate(conf):
    require(conf['format'] == FORMAT and RUN.fullmatch(conf['run'])
            and type(conf['workers']) is int and 1 <= conf['workers'] <= 16
            and type(conf['port']) is int and 1024 <= conf['port'] <= 65535
            and re.fullmatch('[0-9a-f]{24}', conf['token']), 'invalid Kafka run or address')
    hostname(conf['host'])
    return conf


def files(root, names):
    return {n: deps.digest(root/n, 'sha256') for n in names}


def verify_files(root, hashes):
    for name, digest in hashes.items():
        p = root/name
        require(p.is_file() and not p.is_symlink() and deps.digest(p, 'sha256') == digest,
                'missing or changed ' + name)
        if name.endswith('.key') or name == 'server.pem':
            require((stat.S_IMODE(p.stat().st_mode) & 0o077) == 0 and p.stat().st_uid == os.geteuid(),
                    'private Kafka file must be owner-only: ' + name)


def topics(c, w):
    name = f"memoven-{c['run']}-{c['token']}-w{w}"
    return name + '-commands', name + '-replies'


def group(c, w, role):
    return f"memoven-{c['token']}-{role}-{w}"


def principal(c, name):
    return f"CN={name}-{c['token']}"


def auth(root, c, name):
    names = ['ca.pem', name+'.pem', name+'.key']
    if name != 'admin':
        verify_files(root, {n: c['certificates'][n] for n in names[:2]})
    key = root/names[2]
    require(key.is_file() and not key.is_symlink() and not (key.stat().st_mode & 0o077)
            and key.stat().st_uid == os.geteuid(), 'expected a private matching role key')
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    tls.load_cert_chain(root/names[1], key)
    return {'bootstrap.servers': f"{c['host']}:{c['port']}", 'security.protocol': 'ssl',
            'ssl.ca.location': str(root/'ca.pem'), 'ssl.certificate.location': str(root/names[1]),
            'ssl.key.location': str(key), 'ssl.endpoint.identification.algorithm': 'https',
            'enable.ssl.certificate.verification': True,
            'socket.keepalive.enable': True, 'socket.nagle.disable': True}


def clients(root, run, worker, role):
    """Return producer, consumer and topic names. Assign partition 0 explicitly."""
    root = Path(root).resolve(strict=True)
    c = validate(read(root/'client.json'))
    require(role in ('worker', 'controller') and run == c['run']
            and type(worker) is int and 1 <= worker <= c['workers'], 'invalid client route')
    name = f'worker{worker}' if role == 'worker' else 'controller'
    base = auth(root, c, name)
    base['client.id'] = group(c, worker, role)
    producer = {**base, 'enable.idempotence': True, 'acks': 'all', 'linger.ms': 0,
                'queue.buffering.max.messages': 4096, 'queue.buffering.max.kbytes': 16384,
                'max.in.flight.requests.per.connection': 5, 'message.timeout.ms': 15000}
    consumer = {**base, 'group.id': base['client.id'], 'allow.auto.create.topics': False, 'enable.auto.commit': False,
                'enable.auto.offset.store': False, 'auto.offset.reset': 'error',
                'fetch.wait.max.ms': 5, 'fetch.min.bytes': 1, 'queued.max.messages.kbytes': 8192}
    return producer, consumer, *topics(c, worker)


def connected_producer(config,timeout=15):
    """Require a broker-assigned idempotent producer ID before starting the trace clock."""
    from confluent_kafka import Producer
    state = {}
    def sample(text):
        if not state.get('assigned'):
            eos = json.loads(text).get('eos',{})
            state['detail'] = eos
            state['assigned'] = eos.get('producer_id',-1) >= 0 and eos.get('producer_epoch',-1) >= 0
    producer = Producer({**config,'statistics.interval.ms':250,'stats_cb':sample})
    deadline = time.monotonic()+timeout
    while not state.get('assigned'):
        if time.monotonic() > deadline:
            raise TimeoutError('no Kafka producer ID: '+repr(state))
        producer.poll(.05)
    return producer


def environment(root):
    return dict(PATH=os.environ['PATH'], LANG='C.UTF-8', LC_ALL='C.UTF-8',
                HOME=str(root), TMPDIR=str(root/'tmp'))


def certificates(root, c):
    def run(*args):
        subprocess.run(['openssl', *args], check=True, env=environment(root), cwd=root,
                       stdout=subprocess.DEVNULL, timeout=20)

    def key(name):
        run('genpkey', '-algorithm', 'EC', '-pkeyopt', 'ec_paramgen_curve:prime256v1',
            '-out', name+'.key')
        (root/(name+'.key')).chmod(0o600)

    key('ca')
    run('req', '-new', '-x509', '-key', 'ca.key', '-sha256', '-days', '14',
        '-subj', '/'+principal(c,'ca'), '-addext', 'basicConstraints=critical,CA:TRUE,pathlen:0',
        '-addext', 'keyUsage=critical,keyCertSign,cRLSign', '-out', 'ca.pem')
    names = ['server','admin','controller'] + [f'worker{i}' for i in range(1,c['workers']+1)]
    for i, name in enumerate(names, 1):
        key(name)
        server = name == 'server'
        usages = 'clientAuth,serverAuth' if server else 'clientAuth'
        extensions = ['basicConstraints=critical,CA:FALSE', 'keyUsage=critical,digitalSignature',
                      'extendedKeyUsage='+usages]
        if server:
            sans = dict.fromkeys(['IP:127.0.0.1', hostname(c['host'])])
            extensions.append('subjectAltName='+','.join(sans))
        (root/'extensions.cnf').write_text('\n'.join(extensions)+'\n')
        run('req', '-new', '-key', name+'.key', '-out', 'request.csr', '-subj', '/'+principal(c, name))
        run('x509', '-req', '-in', 'request.csr', '-CA', 'ca.pem', '-CAkey', 'ca.key',
            '-set_serial', str(i), '-days', '13', '-sha256', '-extfile', 'extensions.cnf',
            '-out', name+'.pem')
    server = root/'server.pem'
    server.write_bytes((root/'server.key').read_bytes()+server.read_bytes())
    server.chmod(0o600)
    for n in ['request.csr','extensions.cnf','ca.key','server.key']:
        (root/n).unlink()
    c['certificates'] = files(root, ['ca.pem']+[n+'.pem' for n in names[2:]])


def java(root, directory, mib):
    return ['java','-XX:ActiveProcessorCount=1','-XX:+UseSerialGC','-XX:TieredStopAtLevel=1',
            '-Xms128m', f'-Xmx{mib}m', '-XX:MaxDirectMemorySize=128m', '-Xss512k',
            '-XX:-UsePerfData', '-Djava.io.tmpdir='+str(root/'tmp'), '-Duser.home='+str(root),
            '-Dlog4j.configuration=file:./log4j.properties', '-cp', str(directory/'kafka/libs/*')]


def initialize(root, directory, run, workers, host='127.0.0.1', port=39192,
               controller_port=39193, heap_mib=384):
    root = root.resolve()
    directory = directory.resolve(strict=True)
    c = validate(dict(format=FORMAT, run=run, workers=workers, host=host, port=port,
                      token=secrets.token_hex(12)))
    require(1024 <= controller_port <= 65535 and controller_port != port, 'controller port')
    require(256 <= heap_mib <= 4096, 'heap must be 256 to 4096 MiB')
    versions = deps.verify(directory)
    root.mkdir(parents=True, exist_ok=False, mode=0o700)
    (root/'tmp').mkdir(mode=0o700)
    cluster = base64.urlsafe_b64encode(secrets.token_bytes(16)).decode().rstrip('=')
    record(root, 'initialize', cluster=cluster, run=run)
    certificates(root, c)
    save(root/'client.json', c)
    authz = ';'.join('User:'+principal(c, n) for n in ('server','admin'))
    properties = f"""process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:{controller_port}
controller.listener.names=CONTROLLER
listeners=SSL://{host}:{port},CONTROLLER://127.0.0.1:{controller_port}
advertised.listeners=SSL://{host}:{port}
listener.security.protocol.map=SSL:SSL,CONTROLLER:SSL
inter.broker.listener.name=SSL
ssl.client.auth=required
ssl.keystore.type=PEM
ssl.keystore.location=server.pem
ssl.truststore.type=PEM
ssl.truststore.location=ca.pem
ssl.endpoint.identification.algorithm=https
authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer
super.users={authz}
allow.everyone.if.no.acl.found=false
auto.create.topics.enable=false
delete.topic.enable=false
unclean.leader.election.enable=false
default.replication.factor=1
min.insync.replicas=1
offsets.topic.replication.factor=1
offsets.topic.num.partitions=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
num.partitions=1
num.network.threads=2
num.io.threads=2
background.threads=2
num.recovery.threads.per.data.dir=1
log.dirs=records
log.segment.bytes=67108864
log.retention.ms=-1
log.retention.bytes=-1
"""
    (root/'server.properties').write_text(properties, encoding='ascii')
    (root/'log4j.properties').write_text(
        'log4j.rootLogger=INFO, console\nlog4j.appender.console=org.apache.log4j.ConsoleAppender\n'
        'log4j.appender.console.layout=org.apache.log4j.PatternLayout\n'
        'log4j.appender.console.layout.ConversionPattern=%d %-5p [%t] %c - %m%n\n')
    config = files(root,['client.json','server.pem','admin.pem','admin.key','ca.pem',
                         'server.properties','log4j.properties'])
    with (root/'format.log').open('xb') as out:
        subprocess.run([*java(root,directory,heap_mib), 'kafka.tools.StorageTool', 'format',
                        '--cluster-id', cluster, '--config', 'server.properties'],
                       check=True, cwd=root, env=environment(root), stdout=out, stderr=subprocess.STDOUT,
                       timeout=60)
    private = dict(cluster=cluster, deps=str(directory), heap_mib=heap_mib,
                   controller_port=controller_port, files=config,
                   kafka=versions['kafka']['version'], client=versions['client']['version'])
    save(root/'cluster.json',private)
    record(root,'initialized',cluster=cluster)
    return dict(status='initialized', run=run, workers=workers, cluster=cluster,
                host=host, port=port, controller_port=controller_port)


def acl_rules(c, admin):
    """Each principal can only read its incoming topic and write its outgoing one."""
    rules = set()
    for i in range(1, c['workers'] + 1):
        command, reply = topics(c, i)
        for role, subject, send, receive in [('worker', f'worker{i}', reply, command),
                                             ('controller', 'controller', command, reply)]:
            for resource, name, right in [(admin.ResourceType.TOPIC, send, admin.AclOperation.WRITE),
                                          (admin.ResourceType.TOPIC, receive, admin.AclOperation.READ),
                                          (admin.ResourceType.GROUP, group(c,i,role), admin.AclOperation.READ)]:
                rules.add(admin.AclBinding(resource, name, admin.ResourcePatternType.LITERAL,
                                           'User:'+principal(c,subject), '*', right,
                                           admin.AclPermissionType.ALLOW))
    return rules


def inspect_process(pid, token):
    """Use a per-instance token in addition to the pidfd, even after a CLI restart."""
    p = subprocess.run(['ps','-ww','-p',str(pid),'-o','stat=,rss=,time=,args='],
                       capture_output=True, timeout=5, text=True)
    if p.returncode == 1 and not p.stdout.strip():
        return None
    p.check_returncode()
    state, rss, cpu, args = p.stdout.strip().split(maxsplit=3)
    if 'Z' in state:
        return None
    require('-Dmemoven.instance='+token in args.split() and
            args.endswith(' kafka.Kafka server.properties'), 'refusing to manage unrelated process')
    return dict(pid=pid, rss_kib=int(rss), cpu=cpu)


def shutdown(root, token, timeout):
    path = root/'instance.json'
    if not path.exists():
        return dict(status='stopped', previous='absent')
    previous = read(path)
    pid = previous['pid']
    require(type(pid) is int and pid > 1 and previous['token'] == token, 'invalid PID record')
    forced = False
    try:
        fd = os.pidfd_open(pid)
    except ProcessLookupError:
        fd = None
    if fd is not None:
        try:
            status = inspect_process(pid, token)
            if status:
                poll = select.poll()
                poll.register(fd, select.POLLIN)
                record(root, 'shutdown', **status)
                try:
                    signal.pidfd_send_signal(fd, signal.SIGTERM)
                    if not poll.poll(int(timeout * 1000)):
                        forced = True
                        signal.pidfd_send_signal(fd, signal.SIGKILL)
                        require(poll.poll(10000), 'own broker did not exit')
                except ProcessLookupError:
                    pass
        finally:
            os.close(fd)
    proc = CHILDREN.pop(pid, None)
    if proc is not None:
        proc.wait(timeout=5)
    path.unlink()
    record(root, 'stopped', pid=pid, forced=forced)
    return dict(status='stopped', pid=pid, forced=forced)


def provision(root, c, private, pid, timeout, initial):
    from confluent_kafka import admin as a, KafkaException
    opts = auth(root, c, 'admin')
    opts['log_level'] = 0
    deadline = time.monotonic() + timeout

    def remaining():
        left = deadline - time.monotonic()
        if left <= 0:
            raise TimeoutError('Kafka unavailable, inspect broker.log')
        return left

    def metadata():
        while True:
            require(inspect_process(pid, c['token']), 'broker exited, inspect broker.log')
            try:
                result = client.list_topics(timeout=min(1, remaining()))
            except KafkaException:
                time.sleep(.1)
                continue
            require(result.cluster_id == private['cluster'], 'foreign cluster endpoint')
            return result

    client = a.AdminClient(opts)
    wanted = {name for w in range(1,c['workers']+1) for name in topics(c,w)}
    rules = acl_rules(c,a)
    all_acls = a.AclBindingFilter(a.ResourceType.ANY,None,a.ResourcePatternType.ANY,
                                 None,None,a.AclOperation.ANY,a.AclPermissionType.ANY)

    def current():
        return set(client.describe_acls(all_acls, request_timeout=remaining()).result(remaining()))

    def existing(m):
        return {n for n in m.topics if not n.startswith('__')}

    m = metadata()
    if initial:
        # A failed create may have persisted a subset. Never repair an already
        # commissioned cluster with different permissions or a missing topic.
        present = existing(m)
        allowed = current()
        require(present <= wanted and allowed <= rules, 'unexpected initial topic or ACL')
        if wanted - present:
            jobs = [a.NewTopic(name,num_partitions=1,replication_factor=1)
                    for name in sorted(wanted-present)]
            for f in client.create_topics(jobs, request_timeout=remaining()).values():
                f.result(remaining())
        if rules - allowed:
            for f in client.create_acls(list(rules-allowed),request_timeout=remaining()).values():
                f.result(remaining())

    def active(topic):
        if topic.error or set(topic.partitions) != {0}:
            return False
        p = topic.partitions[0]
        return not p.error and p.leader == 1 and p.replicas == [1] and p.isrs == [1]

    while True:
        m = metadata()
        if existing(m) == wanted and all(active(m.topics[n]) for n in wanted) and current() == rules:
            break
        time.sleep(.1)
    if initial:
        save(root/'ready.json',dict(cluster=private['cluster'],topics=sorted(wanted),rules=len(rules)))
    else:
        require(read(root/'ready.json') == dict(cluster=private['cluster'],topics=sorted(wanted),
                                                rules=len(rules)), 'changed commissioning record')
    return dict(status='ready', run=c['run'], cluster=m.cluster_id, host=c['host'], port=c['port'],
                workers=c['workers'], topics=len(wanted), acl_count=len(rules), heap_mib=private['heap_mib'],
                **inspect_process(pid,c['token']))


def manage(root, action, timeout=45):
    root = Path(root).resolve(strict=True)
    require(action in ('start','check','stop') and 1 <= timeout <= 300, 'action or timeout')
    require(root.stat().st_uid == os.geteuid() and not (root.stat().st_mode & 0o077),
            'broker directory must be private')
    with (root/'management.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        c = validate(read(root/'client.json'))
        token = c['token']
        if action == 'stop':
            return shutdown(root,token,timeout)
        private = read(root/'cluster.json')
        verify_files(root,private['files'])
        directory = Path(private['deps'])
        deps.verify(directory)
        sys.path.insert(0,str(directory/'python'))
        path = root/'instance.json'
        created = False
        if action == 'start':
            require(not path.exists(), 'instance exists; check or stop first')
            args = [*java(root,directory,private['heap_mib']), '-Dmemoven.instance='+token,
                    'kafka.Kafka','server.properties']
            with (root/'broker.log').open('ab') as out:
                child = subprocess.Popen(args, cwd=root, env=environment(root), start_new_session=True,
                                         stdin=subprocess.DEVNULL, stdout=out, stderr=subprocess.STDOUT)
            pid = child.pid
            CHILDREN[pid] = child
            try:
                save(path,dict(pid=pid, token=token))
            except BaseException:
                child.terminate()
                child.wait(timeout=30)
                CHILDREN.pop(pid)
                raise
            created = True
        try:
            info = read(path)
            require(info['token'] == token, 'invalid broker instance')
            result = provision(root,c,private,info['pid'],timeout,created and not (root/'ready.json').exists())
            record(root,action,**result)
            return result
        except BaseException as e:
            record(root,action+'-failure',error=str(e))
            if created:
                shutdown(root,token,timeout)
            raise


def provision_client(root, out, role):
    """Stage a role directory for transfer over an authenticated private channel."""
    root, out = Path(root).resolve(strict=True), Path(out).resolve()
    private = read(root/'cluster.json')
    verify_files(root,private['files'])
    c = validate(read(root/'client.json'))
    require(role == 'controller' or role in {f'worker{i}' for i in range(1,c['workers']+1)},
            'unrecognized remote identity')
    auth(root,c,role)
    out.mkdir(mode=0o700,parents=True,exist_ok=False)
    for name in ('client.json','ca.pem',role+'.pem',role+'.key'):
        with (out/name).open('xb') as f:
            os.fchmod(f.fileno(),0o600)
            f.write((root/name).read_bytes())
    auth(out,c,role)
    return dict(status='staged', run=c['run'], role=role)
