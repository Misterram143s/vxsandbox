// Package sandbox runs a warm pool of virtax machines and hands one to each
// task.
//
// One machine is prepared once (from a public image), captured as a point, and
// kept as the template. A task gets a clone of that point: a machine started
// from it with a copy-on-write copy of its boot disk, which is why it is usable
// in a fraction of a second instead of a cold boot. The clone runs the task's
// command, and is removed with its disk afterwards.
package sandbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"vxsandbox/internal/virtax"
)

// Config is what the service runs with.
type Config struct {
	// Image is the OCI image the template machine boots from.
	Image string
	// PoolSize is how many clones are kept warm.
	PoolSize int
	// CPUs and Memory are what a clone gets.
	CPUs   uint32
	Memory uint64
	// Network is the name of the cluster's own network the clones join.
	Network string
	// Egress is what a clone may reach outside that network.
	Egress virtax.Egress
	// Prefix starts every name the service gives a machine, disk or point.
	Prefix string
	// BootTimeout is how long a machine may take to run.
	BootTimeout time.Duration
	// TaskTimeout is the default for one task's command.
	TaskTimeout time.Duration
}

// Label keys: everything the service makes carries them, so a restart can
// tell its own leftovers from anyone else's.
const (
	labelApp  = "app"
	labelRole = "role"
	labelOf   = "vxsandbox"
)

// Template is the point every clone starts from.
type Template struct {
	Point    string
	BootDisk string
	CPUs     uint32
	Memory   uint64
}

// Clone is one machine leased to a task.
type Clone struct {
	Machine string
	Disk    string
	Name    string
	Started time.Time
}

// TaskResult is what one task did.
type TaskResult struct {
	Exit     int    `json:"exit"`
	Signal   string `json:"signal,omitempty"`
	Stdout   string `json:"stdout"`
	Stderr   string `json:"stderr"`
	Clone    string `json:"clone"`
	WaitedMS int64  `json:"waited_ms"`
	ExecMS   int64  `json:"exec_ms"`
	TotalMS  int64  `json:"total_ms"`
}

// Stats are the numbers the service publishes.
type Stats struct {
	Tasks     atomic.Int64
	Failed    atomic.Int64
	Clones    atomic.Int64
	WarmStart atomic.Int64 // nanoseconds of the last clone start
	ExecNanos atomic.Int64 // total of every task's command
	WaitNanos atomic.Int64 // total time tasks spent waiting for a clone
}

// Service is the pool and the work it does.
type Service struct {
	cfg Config
	cl  *virtax.Client
	log *slog.Logger

	mu       sync.Mutex
	template *Template
	live     map[string]*Clone
	closed   bool

	ready    chan *Clone
	refill   chan struct{}
	doneCh   chan struct{}
	attempts atomic.Int64
	wg       sync.WaitGroup

	Stats Stats
}

// New makes a service. It does nothing until Start.
func New(cfg Config, cl *virtax.Client, log *slog.Logger) *Service {
	if cfg.PoolSize < 1 {
		cfg.PoolSize = 1
	}
	if cfg.Prefix == "" {
		cfg.Prefix = "vxsb"
	}
	if cfg.BootTimeout <= 0 {
		cfg.BootTimeout = 2 * time.Minute
	}
	if cfg.TaskTimeout <= 0 {
		cfg.TaskTimeout = 30 * time.Second
	}
	if log == nil {
		log = slog.Default()
	}
	return &Service{
		cfg:    cfg,
		cl:     cl,
		log:    log,
		live:   map[string]*Clone{},
		ready:  make(chan *Clone, cfg.PoolSize),
		refill: make(chan struct{}, 1),
		doneCh: make(chan struct{}),
	}
}

func (s *Service) labels(role string) virtax.Labels {
	return virtax.Labels{labelApp: labelOf, labelRole: role}
}

// Start makes the network, finds or builds the template, removes what an
// earlier run left behind, and fills the pool.
func (s *Service) Start(ctx context.Context) error {
	network, err := s.cl.EnsureNetwork(ctx, s.cfg.Network)
	if err != nil {
		return err
	}
	s.cfg.Network = network

	if err := s.removeLeftovers(ctx); err != nil {
		return err
	}

	template, err := s.ensureTemplate(ctx)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.template = template
	s.mu.Unlock()
	s.log.Info("template ready", "point", template.Point, "disk", template.BootDisk)

	s.wg.Add(1)
	go s.fill()
	return nil
}

// removeLeftovers removes every machine this service made that is not in the
// pool now, which is what a crash leaves behind.
func (s *Service) removeLeftovers(ctx context.Context) error {
	machines, err := s.cl.FindMachines(ctx, s.labels("clone"))
	if err != nil {
		return err
	}
	for _, m := range machines {
		s.log.Info("removing a machine an earlier run left", "machine", m.Id, "name", m.Name)
		if err := s.destroy(ctx, m.Id); err != nil {
			return err
		}
	}
	return nil
}

// ensureTemplate reuses a point an earlier run captured, or builds one: a
// machine from the image, captured, then removed.
func (s *Service) ensureTemplate(ctx context.Context) (*Template, error) {
	if point, err := s.cl.FindPoint(ctx, s.labels("template")); err != nil {
		return nil, err
	} else if point != nil && len(point.Disks) > 0 {
		return &Template{
			Point:    point.Id,
			BootDisk: point.Disks[0].Disk,
			CPUs:     s.cfg.CPUs,
			Memory:   s.cfg.Memory,
		}, nil
	}

	name := s.cfg.Prefix + "-template"
	disk, err := s.cl.DiskFromImage(ctx, s.cfg.Image, name+"-boot", s.labels("template"))
	if err != nil {
		return nil, err
	}

	machine, err := s.cl.StartFromImage(ctx, disk, virtax.MachineSpec{
		Name:    name,
		Labels:  s.labels("template"),
		CPUs:    s.cfg.CPUs,
		Memory:  s.cfg.Memory,
		Network: s.cfg.Network,
		Command: []string{"sh", "-c", "while true; do sleep 3600; done"},
		Egress:  virtax.Egress{},
	})
	if err != nil {
		return nil, err
	}

	boot, cancel := context.WithTimeout(ctx, s.cfg.BootTimeout)
	defer cancel()
	if _, err := s.cl.WaitRunning(boot, machine.ID, 50*time.Millisecond); err != nil {
		_ = s.destroy(boot, machine.ID)
		return nil, err
	}

	point, err := s.cl.Capture(boot, machine.ID, name+"-point", s.labels("template"))
	if err != nil {
		_ = s.destroy(boot, machine.ID)
		return nil, err
	}
	if len(point.Disks) == 0 {
		return nil, fmt.Errorf("the point %s has no disk", point.Id)
	}

	// Pinning keeps the point on every worker, so a clone starts warm wherever
	// the cluster places it. A cluster of one worker has nowhere to pin.
	if err := s.cl.PinPoint(boot, point.Id); err != nil {
		s.log.Info("the point is not pinned", "point", point.Id, "why", err)
	}

	// The machine is not needed any more: the point holds everything, and the
	// disk stays with the point, which still reads it.
	if _, err := s.cl.RemoveMachine(boot, machine.ID); err != nil {
		s.log.Warn("the template machine stays", "machine", machine.ID, "why", err)
	}

	return &Template{
		Point:    point.Id,
		BootDisk: point.Disks[0].Disk,
		CPUs:     s.cfg.CPUs,
		Memory:   s.cfg.Memory,
	}, nil
}

// fill keeps the pool full until the service closes.
func (s *Service) fill() {
	defer s.wg.Done()
	backoff := time.Second
	for {
		if s.isClosed() {
			return
		}
		if len(s.ready) >= s.cfg.PoolSize {
			select {
			case <-s.refill:
			case <-time.After(200 * time.Millisecond):
			}
			continue
		}

		ctx, cancel := context.WithTimeout(context.Background(), s.cfg.BootTimeout+time.Minute)
		clone, err := s.startClone(ctx)
		cancel()
		if err != nil {
			if s.isClosed() {
				return
			}
			s.log.Warn("a clone did not start", "why", err)
			select {
			case <-time.After(backoff):
			case <-s.done():
				return
			}
			if backoff < 30*time.Second {
				backoff *= 2
			}
			continue
		}
		backoff = time.Second
		s.Stats.Clones.Add(1)
		select {
		case s.ready <- clone:
		case <-s.done():
			_ = s.destroy(context.Background(), clone.Machine)
			return
		}
	}
}

// startClone copies the template's boot disk and starts a machine from the
// point with that copy.
func (s *Service) startClone(ctx context.Context) (*Clone, error) {
	s.mu.Lock()
	template := s.template
	s.mu.Unlock()
	if template == nil {
		return nil, errors.New("no template yet")
	}

	started := time.Now()
	name := fmt.Sprintf("%s-%d", s.cfg.Prefix, s.attempts.Add(1))

	disk, err := s.cl.CopyDisk(ctx, template.BootDisk, name+"-boot", s.labels("clone"))
	if err != nil {
		return nil, err
	}
	machine, err := s.cl.StartFromPoint(ctx, template.Point, disk, virtax.MachineSpec{
		Name:    name,
		Labels:  s.labels("clone"),
		CPUs:    template.CPUs,
		Memory:  template.Memory,
		Network: s.cfg.Network,
		Egress:  s.cfg.Egress,
	})
	if err != nil {
		_ = s.cl.RemoveDisk(ctx, disk)
		return nil, err
	}

	boot, cancel := context.WithTimeout(ctx, s.cfg.BootTimeout)
	defer cancel()
	if _, err := s.cl.WaitRunning(boot, machine.ID, 20*time.Millisecond); err != nil {
		_ = s.destroy(boot, machine.ID)
		return nil, err
	}

	clone := &Clone{Machine: machine.ID, Disk: disk, Name: name, Started: started}
	s.Stats.WarmStart.Store(int64(time.Since(started)))
	s.mu.Lock()
	s.live[clone.Machine] = clone
	s.mu.Unlock()
	return clone, nil
}

// Acquire waits for a warm clone.
func (s *Service) Acquire(ctx context.Context) (*Clone, time.Duration, error) {
	began := time.Now()
	select {
	case clone, ok := <-s.ready:
		if !ok {
			return nil, 0, errors.New("the service is closing")
		}
		return clone, time.Since(began), nil
	case <-ctx.Done():
		return nil, 0, ctx.Err()
	}
}

// RunTask leases a clone, runs the command in it and gives the clone back,
// which removes it.
func (s *Service) RunTask(ctx context.Context, command []string, timeout time.Duration) (*TaskResult, error) {
	if len(command) == 0 {
		return nil, errors.New("no command")
	}
	if timeout <= 0 {
		timeout = s.cfg.TaskTimeout
	}

	began := time.Now()
	clone, waited, err := s.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	s.Stats.WaitNanos.Add(int64(waited))
	defer func() {
		s.giveBack(clone)
	}()

	run, cancel := context.WithTimeout(ctx, timeout+5*time.Second)
	defer cancel()
	execBegan := time.Now()
	result, err := s.cl.Exec(run, clone.Machine, command, timeout)
	execTook := time.Since(execBegan)
	if err != nil {
		s.Stats.Failed.Add(1)
		return nil, err
	}
	s.Stats.ExecNanos.Add(int64(execTook))

	return &TaskResult{
		Exit:     result.Code,
		Signal:   result.Signal,
		Stdout:   result.Stdout,
		Stderr:   result.Stderr,
		Clone:    clone.Machine,
		WaitedMS: waited.Milliseconds(),
		ExecMS:   execTook.Milliseconds(),
		TotalMS:  time.Since(began).Milliseconds(),
	}, nil
}

// giveBack removes the clone and asks for another one in its place.
func (s *Service) giveBack(clone *Clone) {
	s.Stats.Tasks.Add(1)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := s.destroy(ctx, clone.Machine); err != nil {
		s.log.Warn("a clone was not removed", "machine", clone.Machine, "why", err)
	}
	s.mu.Lock()
	delete(s.live, clone.Machine)
	s.mu.Unlock()
	select {
	case s.refill <- struct{}{}:
	default:
	}
}

// destroy removes a machine and the disks it had.
func (s *Service) destroy(ctx context.Context, machine string) error {
	left, err := s.cl.RemoveMachine(ctx, machine)
	if err != nil {
		return err
	}
	var firstErr error
	for _, disk := range left {
		if err := s.cl.RemoveDisk(ctx, disk); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
	}
	s.mu.Lock()
	if clone, ok := s.live[machine]; ok {
		delete(s.live, machine)
		if clone.Disk != "" && !contains(left, clone.Disk) {
			if err := s.cl.RemoveDisk(ctx, clone.Disk); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	s.mu.Unlock()
	return firstErr
}

func contains(haystack []string, needle string) bool {
	for _, item := range haystack {
		if item == needle {
			return true
		}
	}
	return false
}

// Close stops filling the pool and removes every clone.
func (s *Service) Close(ctx context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	close(s.doneCh)
	s.mu.Unlock()

	s.wg.Wait()
	for {
		select {
		case clone := <-s.ready:
			if err := s.destroy(ctx, clone.Machine); err != nil {
				s.log.Warn("a clone was not removed", "machine", clone.Machine, "why", err)
			}
		default:
			return nil
		}
	}
}

// done is closed when the service closes.
func (s *Service) done() <-chan struct{} { return s.doneCh }

// isClosed says whether Close has been called.
func (s *Service) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}
