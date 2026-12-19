package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"golang.org/x/sys/unix"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"

	runcopts "github.com/containerd/containerd/api/types/runc/options"
	cd "github.com/containerd/containerd/v2/client"
	"github.com/containerd/containerd/v2/pkg/cio"
	"github.com/containerd/containerd/v2/pkg/namespaces"
	"github.com/containerd/errdefs"
	specs "github.com/opencontainers/runtime-spec/specs-go"
)

// Match Python time.monotonic_ns() on Linux. Use one epoch for both processes.
var epoch, _ = strconv.ParseInt(os.Getenv("MEMOVEN_EPOCH"), 10, 64)

func us() int64 {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &ts); err != nil {
		panic(err)
	}
	return ts.Nano()/1000 - epoch
}

func read(path string) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return "-"
	}
	return strings.TrimSpace(string(b))
}
func affinity(pid string) string {
	for _, s := range strings.Split(read("/proc/"+pid+"/status"), "\n") {
		if strings.HasPrefix(s, "Cpus_allowed_list:") {
			return strings.Fields(s)[1]
		}
	}
	return "-"
}

var hard = os.Getenv("OVEN_HARD")
var leaf = read("/proc/self/cgroup")
var cg = strings.TrimSuffix(leaf, "/oven-runtime")
var taskQuota, _ = strconv.ParseInt(os.Getenv("OVEN_QUOTA_US"), 10, 64)
var taskPeriod uint64 = 10000
var group = "/sys/fs/cgroup" + strings.TrimPrefix(cg, "0::")
var cpus = affinity("self")
var ns = os.Getenv("MEMOVEN_NS")
var ctx = namespaces.WithNamespace(context.Background(), ns)
var client *cd.Client
var work, _ = os.Getwd()
var pidlog = log.New(os.Stderr, "", 0)

func memory() string { return read(group + "/memory.current") }

type command struct {
	seq, req int64
}

type result struct {
	pid                                 uint32
	begin, created, task, started, boot int64
}

type instance struct {
	id      string
	box     cd.Container
	task    cd.Task
	stdin   *io.PipeWriter
	stdout  *io.PipeReader
	replies chan string
	exited  <-chan cd.ExitStatus
}

func (i *instance) receive(wait time.Duration) (string, error) {
	select {
	case s, ok := <-i.replies:
		if !ok {
			return "", io.ErrUnexpectedEOF
		}
		return s, nil
	case <-time.After(wait):
		return "", errors.New("guest timed out")
	}
}

var errBeforeTask = errors.New("NewTask")

func (i *instance) spawn(r *result) error {
	spec := &specs.Spec{
		Version: specs.Version,
		Root:    &specs.Root{Path: filepath.Join(work, "rootfs"), Readonly: true},
		Process: &specs.Process{Args: []string{"/guest"}, Env: []string{"LANG=C", "HOME=/", "OPENSSL_CONF=/dev/null"}, Cwd: "/", NoNewPrivileges: true, Capabilities: &specs.LinuxCapabilities{}},
		Mounts: []specs.Mount{
			{Destination: "/proc", Type: "proc", Source: "proc", Options: []string{"nosuid", "noexec", "nodev"}},
			{Destination: "/dev", Type: "tmpfs", Source: "tmpfs", Options: []string{"nosuid", "noexec", "mode=755", "size=1m"}},
		},
		Linux: &specs.Linux{CgroupsPath: strings.TrimPrefix(cg, "0::") + "/" + i.id, Namespaces: []specs.LinuxNamespace{{Type: specs.PIDNamespace}, {Type: specs.MountNamespace}, {Type: specs.IPCNamespace}, {Type: specs.UTSNamespace}, {Type: specs.NetworkNamespace}}},
	}
	if taskQuota > 0 {
		spec.Linux.Resources = &specs.LinuxResources{CPU: &specs.LinuxCPU{Quota: &taskQuota, Period: &taskPeriod}}
	}
	timeout, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var e error
	i.box, e = client.NewContainer(timeout, i.id, cd.WithRuntime("io.containerd.runc.v2", &runcopts.Options{NoNewKeyring: true}), cd.WithSpec(spec))
	if e != nil {
		return fmt.Errorf("NewContainer: %w", e)
	}
	r.created = us()
	sr, sw := io.Pipe()
	or, ow := io.Pipe()
	i.stdin = sw
	i.stdout = or
	replies := make(chan string, 2)
	i.replies = replies
	go func() {
		defer close(replies)
		s := bufio.NewScanner(or)
		for s.Scan() {
			replies <- s.Text()
		}
	}()
	taskCtx, cancelTask := context.WithTimeout(timeout, 8*time.Second)
	i.task, e = i.box.NewTask(taskCtx, cio.NewCreator(cio.WithStreams(sr, ow, os.Stderr), cio.WithFIFODir(work+"/fifo")))
	cancelTask()
	if e != nil {
		return fmt.Errorf("%w: %w", errBeforeTask, e)
	}
	r.task = us()
	r.pid = i.task.Pid()
	pid := strconv.Itoa(int(r.pid))
	path := read("/proc/" + pid + "/cgroup")
	var cpuset unix.CPUSet
	if err := unix.SchedGetaffinity(0, &cpuset); err != nil {
		return err
	}
	if err := unix.SchedSetaffinity(int(r.pid), &cpuset); err != nil {
		return err
	}
	mask := affinity(pid)
	limit := read(group + "/memory.max")
	pidlog.Printf("PID %d %s %d %s %s %s %s", us(), i.id, r.pid, path, mask, limit, memory())
	if path != cg+"/"+i.id || mask != cpus || limit != hard {
		return errors.New("bad task cgroup, affinity or limit")
	}
	if taskQuota > 0 {
		actual := read(group + "/" + i.id + "/cpu.max")
		if actual != fmt.Sprintf("%d %d", taskQuota, taskPeriod) {
			return fmt.Errorf("task quota differs: %q", actual)
		}
		pidlog.Printf("CPU_LIMIT %s %d %s", i.id, r.pid, actual)
	}
	if _, err := os.Stat(group + "/" + i.id + "/memory.events"); err != nil {
		pidlog.Printf("PARENT_EVENTS %d %s %s", us(), i.id, read(group+"/memory.max"))
	}
	if e = i.task.Start(timeout); e != nil {
		return fmt.Errorf("start: %w", e)
	}
	r.started = us()
	wait, e := i.task.Wait(ctx)
	if e != nil {
		return e
	}
	// Publish the *original* wait result before permitting task deletion.
	// WithProcessKill registers another wait internally. Racing those two
	// can remove the shim while the first RPC is still returning.
	finished := make(chan cd.ExitStatus, 1)
	i.exited = finished
	go func() {
		defer close(finished)
		exit, ok := <-wait
		if ok {
			if err := exit.Error(); err != nil {
				pidlog.Printf("WAIT_ERROR %d %s %q", us(), i.id, err)
			}
			pidlog.Printf("EXIT %d %s %d %s", us(), i.id, exit.ExitCode(), memory())
		}
		ow.Close()
		sr.Close()
		if ok {
			finished <- exit
		}
	}()
	s, e := i.receive(10 * time.Second)
	if e != nil || s != "BOOT 1" {
		return fmt.Errorf("missing PID-1 handshake: %q %v", s, e)
	}
	r.boot = us()
	if affinity(pid) != cpus || read("/proc/"+pid+"/cgroup") != path {
		return errors.New("post-exec task changed cgroup or affinity")
	}
	pidlog.Printf("BOOT %d %s %d %s %s %s", us(), i.id, r.pid, path, cpus, memory())
	return nil
}

// Retry only before a task exists. Never retry Start, Init or Run. Keep the
// slot charged throughout and retain the original begin timestamp in the ACK.
func (i *instance) provision(c command, r *result) error {
	err := i.spawn(r)
	if !errors.Is(err, errBeforeTask) || i.task != nil || r.pid != 0 {
		return err
	}
	pidlog.Printf("ATTEMPT_FAILED %d %d %s %d %d %d %q", us(), c.seq, i.id, c.req, r.begin, r.created, err.Error())
	check, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	task, lookup := i.box.Task(check, nil)
	if task != nil || !errdefs.IsNotFound(lookup) {
		if task != nil {
			i.task = task
		}
		return fmt.Errorf("ambiguous task state after %w: %v", err, lookup)
	}
	if raw, e := os.ReadFile(group + "/" + i.id + "/cgroup.procs"); (e != nil && !os.IsNotExist(e)) || len(strings.TrimSpace(string(raw))) > 0 {
		return fmt.Errorf("cannot exclude live process after %w", err)
	}
	if e := i.close(); e != nil {
		return fmt.Errorf("cleanup after %w: %v", err, e)
	}
	previous := i.id
	i.id += "-a2"
	pidlog.Printf("RETRY %d %d %s %s %d", us(), c.seq, previous, i.id, c.req)
	r.created = 0
	return i.spawn(r)
}
func (i *instance) close() error { return i.shutdown(false) }
func (i *instance) shutdown(graceful bool) error {
	var observation error
	timeout, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if graceful && taskQuota > 0 {
		stats := strings.ReplaceAll(read(group+"/"+i.id+"/cpu.stat"), "\n", " ")
		pidlog.Printf("CPU_USAGE %s %s", i.id, stats)
	}
	if i.stdin != nil {
		i.stdin.Close()
		i.stdout.Close()
	}
	if i.task != nil {
		pid := i.task.Pid()
		var waited *cd.ExitStatus
		if i.exited != nil {
			if !graceful {
				if err := i.task.Kill(timeout, syscall.SIGKILL, cd.WithKillAll); err != nil && !errdefs.IsNotFound(err) && !errdefs.IsFailedPrecondition(err) {
					pidlog.Printf("ABORT_KILL_ERROR %d %s %q", us(), i.id, err)
				}
			}
			select {
			case status, ok := <-i.exited:
				if !ok {
					observation = errors.New("no wait result")
				} else if status.Error() != nil {
					observation = fmt.Errorf("wait RPC: %w", status.Error())
				} else {
					waited = &status
					if graceful && status.ExitCode() != 0 {
						observation = fmt.Errorf("guest shutdown status %d", status.ExitCode())
					}
				}
			case <-time.After(8 * time.Second):
				observation = errors.New("wait for guest exit timed out")
			}
			i.exited = nil
		} else if graceful {
			observation = errors.New("missing initial wait")
		}
		// An incomplete startup or broken Wait still needs cleanup. A
		// missing observation cannot become a successful normal release.
		var opts []cd.ProcessDeleteOpts
		if waited == nil {
			opts = append(opts, cd.WithProcessKill)
		}
		es, e := i.task.Delete(timeout, opts...)
		if e != nil {
			return fmt.Errorf("task delete: %w", e)
		}
		if es != nil {
			pidlog.Printf("REAP %d %s %d %d %s", us(), i.id, pid, es.ExitCode(), memory())
			if waited != nil && es.ExitCode() != waited.ExitCode() {
				observation = fmt.Errorf("wait %d, delete %d", waited.ExitCode(), es.ExitCode())
			}
		} else if graceful {
			observation = errors.New("missing task delete status")
		}
		if _, e := os.Stat("/proc/" + strconv.Itoa(int(pid))); !os.IsNotExist(e) {
			return errors.New("task PID not released")
		}
		i.task = nil
	}
	if i.box != nil {
		if e := i.box.Delete(timeout); e != nil {
			return fmt.Errorf("container delete: %w", e)
		}
		i.box = nil
	}
	return observation
}

func runDaemon() error {
	if runtime.GOARCH != "amd64" {
		return errors.New("unsupported architecture for worker isolation")
	}
	runtime.LockOSThread()
	if _, err := unix.KeyctlInt(unix.KEYCTL_JOIN_SESSION_KEYRING, 0, 0, 0, 0); err != nil {
		return fmt.Errorf("new anonymous runtime keyring: %w", err)
	}
	if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
		return err
	}
	// seccomp_data.arch and seccomp_data.nr. Reject other syscall ABIs.
	const deny = unix.SECCOMP_RET_ERRNO | uint32(unix.EPERM)
	f := []unix.SockFilter{
		{Code: unix.BPF_LD | unix.BPF_W | unix.BPF_ABS, K: 4},
		{Code: unix.BPF_JMP | unix.BPF_JEQ | unix.BPF_K, Jt: 1, K: unix.AUDIT_ARCH_X86_64},
		{Code: unix.BPF_RET | unix.BPF_K, K: deny},
		{Code: unix.BPF_LD | unix.BPF_W | unix.BPF_ABS, K: 0},
		{Code: unix.BPF_JMP | unix.BPF_JGE | unix.BPF_K, Jt: 4, K: 0x40000000},
		{Code: unix.BPF_JMP | unix.BPF_JEQ | unix.BPF_K, Jt: 3, K: unix.SYS_KEYCTL},
		{Code: unix.BPF_JMP | unix.BPF_JEQ | unix.BPF_K, Jt: 2, K: unix.SYS_ADD_KEY},
		{Code: unix.BPF_JMP | unix.BPF_JEQ | unix.BPF_K, Jt: 1, K: unix.SYS_REQUEST_KEY},
		{Code: unix.BPF_RET | unix.BPF_K, K: unix.SECCOMP_RET_ALLOW},
		{Code: unix.BPF_RET | unix.BPF_K, K: deny},
	}
	prog := unix.SockFprog{Len: uint16(len(f)), Filter: &f[0]}
	err := unix.Prctl(unix.PR_SET_SECCOMP, unix.SECCOMP_MODE_FILTER, uintptr(unsafe.Pointer(&prog)), 0, 0)
	runtime.KeepAlive(prog)
	if err != nil {
		return fmt.Errorf("isolate worker runtime: %w", err)
	}
	fmt.Fprintln(os.Stderr, "OVEN_RUNTIME private-empty-session key-syscalls-denied")
	return syscall.Exec(filepath.Join(os.Getenv("MEMOVEN_BIN"), "containerd"), []string{"containerd", "-c", filepath.Join(work, "config.toml")}, os.Environ())
}

// The first frame asks for a new container. All later frames are opaque
// guest writes, except for an explicit request to wait and reap after Q.
func serve(conn net.Conn) (err error) {
	defer conn.Close()
	input := bufio.NewScanner(conn)
	input.Buffer(nil, 4096)
	var id int64
	var c command
	if !input.Scan() {
		return io.ErrUnexpectedEOF
	}
	if n, e := fmt.Sscan(input.Text(), &id, &c.seq, &c.req); e != nil || n != 3 || id <= 0 {
		return errors.New("missing container identifier")
	}
	i := &instance{id: fmt.Sprintf("m%08x", id)}
	defer func() {
		if err != nil {
			if e := i.close(); e != nil {
				pidlog.Printf("CLEANUP %s %v", i.id, e)
			}
		}
	}()
	r := result{begin: us()}
	if err = i.provision(c, &r); err != nil {
		return err
	}
	if _, err = fmt.Fprintln(conn, r.pid, r.created, r.task, r.started, r.boot); err != nil {
		return err
	}
	for input.Scan() {
		frame := input.Text()
		if strings.HasPrefix(frame, "STOP ") {
			seq, e := strconv.ParseInt(frame[5:], 10, 64)
			if e != nil {
				return e
			}
			pidlog.Printf("QUIT %d %s %d %d", us(), i.id, r.pid, seq)
			if _, err = io.WriteString(i.stdin, "Q 0 0 0 0 0 0 0 0 0 0\n"); err != nil {
				return err
			}
			if err = i.shutdown(true); err != nil {
				return err
			}
			_, err = fmt.Fprintln(conn, "REAPED")
			return err
		}
		if _, err = io.WriteString(i.stdin, frame+"\n"); err != nil {
			return err
		}
		reply, e := i.receive(60 * time.Second)
		if e != nil {
			return e
		}
		if _, err = fmt.Fprintln(conn, reply); err != nil {
			return err
		}
	}
	return io.ErrUnexpectedEOF
}

func run() error {
	if os.Getenv("OVEN_ISOLATED_DAEMON") != "1" || !strings.HasPrefix(ns, "memoven-") ||
		epoch <= 0 || taskQuota != 5000 || cg == leaf || hard != strconv.Itoa(30517<<20) ||
		!strings.HasPrefix(cg, "0::/user.slice/") || !strings.HasSuffix(cg, "/"+ns+".scope") ||
		read(group+"/memory.max") != hard || cpus == "-" {
		return errors.New("bad private runtime or CPU domain")
	}
	var e error
	client, e = cd.New("/run/memoven.sock", cd.WithDefaultNamespace(ns), cd.WithTimeout(10*time.Second))
	if e != nil {
		return e
	}
	defer client.Close()
	listener, e := net.Listen("unix", "/run/memoven-helper.sock")
	if e != nil {
		return e
	}
	defer listener.Close()
	go func() {
		io.Copy(io.Discard, os.Stdin)
		listener.Close()
	}()
	fmt.Println("READY")
	var wg sync.WaitGroup
	var failures sync.Once
	var failure error
	for {
		conn, err := listener.Accept()
		if err != nil {
			if !errors.Is(err, net.ErrClosed) {
				return err
			}
			break
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := serve(conn); err != nil {
				pidlog.Println("ABORT", err)
				failures.Do(func() { failure = err })
			}
		}()
	}
	wg.Wait()
	check, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	boxes, err := client.Containers(check)
	pidlog.Printf("FINISH %d count=%d memory=%s err=%v", us(), len(boxes), memory(), err)
	if err != nil || len(boxes) != 0 {
		return fmt.Errorf("incomplete cleanup count=%d err=%v", len(boxes), err)
	}
	return failure
}

func main() {
	if len(os.Args) == 2 && os.Args[1] == "--private-daemon" {
		log.Fatal(runDaemon())
	}
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
