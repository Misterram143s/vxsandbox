// Package fake is a control plane in memory, for tests.
//
// It answers the same gRPC services the real cluster does, for the calls this
// service makes: networks, disks, machines, points and exec. It is not a
// simulator of virtax: it has no VMs, no storage and no network. What it does
// have is the shape of the API, so the sandbox's own logic (the template, the
// warm pool, the cleanup, the egress rules, the errors) is tested without a
// cluster, and a live run only has to confirm what the tests already cover.
package fake

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	clusterserver "vxsandbox/internal/api/virtax/cluster/cluster"
	diskserver "vxsandbox/internal/api/virtax/control/disk"
	insideserver "vxsandbox/internal/api/virtax/control/inside"
	machineserver "vxsandbox/internal/api/virtax/control/machine"
	networkserver "vxsandbox/internal/api/virtax/control/network"
	pointserver "vxsandbox/internal/api/virtax/control/point"
	machinepb "vxsandbox/internal/api/virtax/machine/machine"
	modelpb "vxsandbox/internal/api/virtax/machine/model"
)

// Fake is one cluster's worth of state, in memory.
type Fake struct {
	// Boot is how long a machine takes to run after it is made.
	Boot time.Duration
	// DiskTime is how long a disk made from an image takes to be ready.
	DiskTime time.Duration

	address string

	mu       sync.Mutex
	counter  int
	disks    map[string]*diskRecord
	machines map[string]*machineRecord
	points   map[string]*pointRecord
	networks map[string]*networkRecord
	calls    []string
}

type diskRecord struct {
	disk    *modelpb.Disk
	readyAt time.Time
	from    string
}

type machineRecord struct {
	placed   *clusterserver.Placed
	bootDisk string
	devices  []*modelpb.Device
	inside   *modelpb.Inside
	point    string
	runAt    time.Time
	stopped  bool
	removed  bool
	captured int
}

type pointRecord struct {
	point *modelpb.Point
}

type networkRecord struct {
	network *modelpb.Network
}

// New makes an empty cluster.
func New() *Fake {
	return &Fake{
		Boot:     40 * time.Millisecond,
		DiskTime: 20 * time.Millisecond,
		disks:    map[string]*diskRecord{},
		machines: map[string]*machineRecord{},
		points:   map[string]*pointRecord{},
		networks: map[string]*networkRecord{},
	}
}

// Address is where the fake answers, once it has started.
func (f *Fake) Address() string { return f.address }

// Start answers on a port of the loopback address and returns its address.
func (f *Fake) Start() (string, *grpc.Server, error) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, err
	}
	f.address = lis.Addr().String()
	return f.address, f.Serve(lis), nil
}

// Serve answers on the listener until it is closed.
func (f *Fake) Serve(lis net.Listener) *grpc.Server {
	f.address = lis.Addr().String()
	server := grpc.NewServer()
	machineserver.RegisterMachineServer(server, &machines{f: f})
	diskserver.RegisterDiskServer(server, &disks{f: f})
	pointserver.RegisterPointServer(server, &points{f: f})
	networkserver.RegisterNetworkServer(server, &networks{f: f})
	insideserver.RegisterInsideServer(server, &inside{f: f})
	go func() { _ = server.Serve(lis) }()
	return server
}

// Listen starts a fake on a port of the loopback address and returns its
// address. The server stops with the test.
func Listen() (*Fake, string, *grpc.Server, error) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, "", nil, err
	}
	f := New()
	server := f.Serve(lis)
	return f, lis.Addr().String(), server, nil
}

func (f *Fake) id(prefix string) string {
	f.counter++
	return fmt.Sprintf("%s_%04d", prefix, f.counter)
}

func (f *Fake) record(call string) {
	f.calls = append(f.calls, call)
}

// Calls returns what the fake was asked for, oldest first.
func (f *Fake) Calls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

// MachinesLeft returns the machines that still exist.
func (f *Fake) MachinesLeft() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for id, rec := range f.machines {
		if !rec.removed {
			out = append(out, id)
		}
	}
	return out
}

// DisksLeft returns the disks that still exist.
func (f *Fake) DisksLeft() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, 0, len(f.disks))
	for id := range f.disks {
		out = append(out, id)
	}
	return out
}

// Points returns every point, newest last.
func (f *Fake) Points() []*modelpb.Point {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*modelpb.Point, 0, len(f.points))
	for _, rec := range f.points {
		out = append(out, rec.point)
	}
	return out
}

// MachineDevices returns the devices of a machine, for checking egress rules.
func (f *Fake) MachineDevices(id string) []*modelpb.Device {
	f.mu.Lock()
	defer f.mu.Unlock()
	if rec, ok := f.machines[id]; ok {
		return rec.devices
	}
	return nil
}

// MachineByName finds a machine by its name.
func (f *Fake) MachineByName(name string) *clusterserver.Placed {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, rec := range f.machines {
		if rec.placed.Name == name && !rec.removed {
			return rec.placed
		}
	}
	return nil
}

// phase answers with the phase the cluster would report now.
func (rec *machineRecord) phase(now time.Time) machinepb.Phase {
	switch {
	case rec.stopped:
		return machinepb.Phase_PHASE_STOPPED
	case now.After(rec.runAt):
		return machinepb.Phase_PHASE_RUNNING
	default:
		return machinepb.Phase_PHASE_STOPPED
	}
}

func (rec *machineRecord) placedNow(now time.Time) *clusterserver.Placed {
	out := proto.Clone(rec.placed).(*clusterserver.Placed)
	out.Phase = rec.phase(now)
	if rec.stopped {
		out.Wanted = machinepb.Phase_PHASE_STOPPED
	} else {
		out.Wanted = machinepb.Phase_PHASE_RUNNING
	}
	return out
}

// ---------------------------------------------------------------- networks

type networks struct {
	networkserver.UnimplementedNetworkServer
	f *Fake
}

func (s *networks) Create(ctx context.Context, req *networkserver.CreateRequest) (*modelpb.Network, error) {
	s.f.mu.Lock()
	defer s.f.mu.Unlock()
	name := ""
	if req.Described != nil && req.Described.Name != nil {
		name = *req.Described.Name
	}
	for _, rec := range s.f.networks {
		if rec.network.Name == name {
			return nil, status.Errorf(codes.InvalidArgument, "a network named %q exists", name)
		}
	}
	net := &modelpb.Network{Id: s.f.id("net"), Name: name}
	if req.Described != nil && req.Described.Labels != nil {
		net.Labels = req.Described.Labels.Labels
	}
	s.f.networks[net.Id] = &networkRecord{network: net}
	s.f.record("network create " + name)
	return proto.Clone(net).(*modelpb.Network), nil
}

func (s *networks) Get(ctx context.Context, req *networkserver.GetRequest) (*modelpb.Network, error) {
	s.f.mu.Lock()
	defer s.f.mu.Unlock()
	rec, ok := s.f.networks[req.Network]
	if !ok {
		return nil, status.Error(codes.NotFound, "no such network")
	}
	return proto.Clone(rec.network).(*modelpb.Network), nil
}

func (s *networks) List(ctx context.Context, req *networkserver.ListRequest) (*networkserver.ListAnswer, error) {
	s.f.mu.Lock()
	defer s.f.mu.Unlock()
	answer := &networkserver.ListAnswer{}
	for _, rec := range s.f.networks {
		if req.Matching != nil && req.Matching.Name != nil && rec.network.Name != *req.Matching.Name {
			continue
		}
		answer.Networks = append(answer.Networks, proto.Clone(rec.network).(*modelpb.Network))
	}
	return answer, nil
}

func (s *networks) Remove(ctx context.Context, req *networkserver.RemoveRequest) (*networkserver.RemoveAnswer, error) {
	s.f.mu.Lock()
	defer s.f.mu.Unlock()
	if _, ok := s.f.networks[req.Network]; !ok {
		return nil, status.Error(codes.NotFound, "no such network")
	}
	delete(s.f.networks, req.Network)
	return &networkserver.RemoveAnswer{Removed: req.Network}, nil
}

// ------------------------------------------------------------------- disks

type disks struct {
	diskserver.UnimplementedDiskServer
	f *Fake
}

func (s *disks) FromImage(ctx context.Context, req *diskserver.FromImageRequest) (*modelpb.Disk, error) {
	if req.Image == "" {
		return nil, status.Error(codes.InvalidArgument, "no image")
	}
	return s.f.makeDisk(req.Described, req.Image, s.f.DiskTime), nil
}

func (s *disks) Create(ctx context.Context, req *diskserver.CreateRequest) (*modelpb.Disk, error) {
	return s.f.makeDisk(req.Described, "", 0), nil
}

func (s *disks) Copy(ctx context.Context, req *diskserver.CopyRequest) (*modelpb.Disk, error) {
	s.f.mu.Lock()
	from, ok := s.f.disks[req.Disk]
	s.f.mu.Unlock()
	if !ok {
		return nil, status.Error(codes.NotFound, "no such disk")
	}
	return s.f.makeDisk(req.Described, from.from, 0), nil
}

func (f *Fake) makeDisk(described *modelpb.Described, from string, readyAfter time.Duration) *modelpb.Disk {
	f.mu.Lock()
	defer f.mu.Unlock()
	disk := &modelpb.Disk{Id: f.id("dsk"), Ready: readyAfter == 0, Size: 10 << 30}
	if described != nil && described.Name != nil {
		disk.Name = *described.Name
	}
	if described != nil && described.Labels != nil {
		disk.Labels = described.Labels.Labels
	}
	f.disks[disk.Id] = &diskRecord{disk: disk, readyAt: time.Now().Add(readyAfter), from: from}
	f.record("disk made " + disk.Name)
	return proto.Clone(disk).(*modelpb.Disk)
}

func (s *disks) Get(ctx context.Context, req *diskserver.GetRequest) (*modelpb.Disk, error) {
	s.f.mu.Lock()
	defer s.f.mu.Unlock()
	rec, ok := s.f.disks[req.Disk]
	if !ok {
		return nil, status.Error(codes.NotFound, "no such disk")
	}
	out := proto.Clone(rec.disk).(*modelpb.Disk)
	out.Ready = time.Now().After(rec.readyAt)
	return out, nil
}

func (s *disks) List(ctx context.Context, req *diskserver.ListRequest) (*diskserver.ListAnswer, error) {
	s.f.mu.Lock()
	defer s.f.mu.Unlock()
	answer := &diskserver.ListAnswer{}
	for _, rec := range s.f.disks {
		out := proto.Clone(rec.disk).(*modelpb.Disk)
		out.Ready = time.Now().After(rec.readyAt)
		answer.Disks = append(answer.Disks, out)
	}
	return answer, nil
}

func (s *disks) Ready(ctx context.Context, req *diskserver.ReadyRequest) (*modelpb.Disk, error) {
	for {
		s.f.mu.Lock()
		rec, ok := s.f.disks[req.Disk]
		s.f.mu.Unlock()
		if !ok {
			return nil, status.Error(codes.NotFound, "no such disk")
		}
		if !time.Now().Before(rec.readyAt) {
			out := proto.Clone(rec.disk).(*modelpb.Disk)
			out.Ready = true
			return out, nil
		}
		select {
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func (s *disks) Remove(ctx context.Context, req *diskserver.RemoveRequest) (*diskserver.RemoveAnswer, error) {
	s.f.mu.Lock()
	defer s.f.mu.Unlock()
	if _, ok := s.f.disks[req.Disk]; !ok {
		return nil, status.Error(codes.NotFound, "no such disk")
	}
	for _, rec := range s.f.machines {
		if rec.removed {
			continue
		}
		if rec.bootDisk == req.Disk {
			return nil, status.Error(codes.FailedPrecondition, "the disk is in use")
		}
	}
	for _, rec := range s.f.points {
		for _, d := range rec.point.Disks {
			if d.Disk == req.Disk {
				return nil, status.Error(codes.FailedPrecondition, "a point holds the disk")
			}
		}
	}
	delete(s.f.disks, req.Disk)
	return &diskserver.RemoveAnswer{Removed: req.Disk}, nil
}

func (s *disks) Pin(ctx context.Context, req *diskserver.PinRequest) (*modelpb.Disk, error) {
	s.f.mu.Lock()
	defer s.f.mu.Unlock()
	rec, ok := s.f.disks[req.Disk]
	if !ok {
		return nil, status.Error(codes.NotFound, "no such disk")
	}
	return proto.Clone(rec.disk).(*modelpb.Disk), nil
}

func (s *disks) Unpin(ctx context.Context, req *diskserver.UnpinRequest) (*modelpb.Disk, error) {
	return s.Pin(ctx, &diskserver.PinRequest{Disk: req.Disk})
}

// ---------------------------------------------------------------- machines

type machines struct {
	machineserver.UnimplementedMachineServer
	f *Fake
}

func (s *machines) Create(ctx context.Context, req *machineserver.CreateRequest) (*clusterserver.Placed, error) {
	s.f.mu.Lock()
	defer s.f.mu.Unlock()

	name := ""
	if req.Described != nil && req.Described.Name != nil {
		name = *req.Described.Name
	}
	for _, rec := range s.f.machines {
		if rec.placed.Name == name && !rec.removed {
			return nil, status.Errorf(codes.InvalidArgument, "a machine named %q exists", name)
		}
	}

	rec := &machineRecord{
		placed: &clusterserver.Placed{
			Id:    s.f.id("mch"),
			Name:  name,
			On:    proto.String("worker-0"),
			Shape: &modelpb.Shape{},
		},
		devices: req.Devices,
	}
	if req.Described != nil && req.Described.Labels != nil {
		rec.placed.Labels = req.Described.Labels.Labels
	}

	switch start := req.Start.GetFrom().(type) {
	case *modelpb.Start_Oci:
		disk, ok := s.f.disks[start.Oci.Disk]
		if !ok {
			return nil, status.Error(codes.NotFound, "no such disk")
		}
		if time.Now().Before(disk.readyAt) {
			return nil, status.Error(codes.FailedPrecondition, "the disk is not ready")
		}
		rec.bootDisk = start.Oci.Disk
		rec.placed.Shape.Cpus = start.Oci.Size.GetCpus()
		rec.placed.Shape.Memory = start.Oci.Size.GetMemory()
		rec.placed.Shape.Kind = modelpb.Kind_KIND_OCI
		rec.inside = start.Oci.Inside
	case *modelpb.Start_Point:
		point, ok := s.f.points[start.Point.Point]
		if !ok {
			return nil, status.Error(codes.NotFound, "no such point")
		}
		if !point.point.Ready {
			return nil, status.Error(codes.FailedPrecondition, "the point is not ready")
		}
		if _, ok := s.f.disks[start.Point.Disk]; !ok {
			return nil, status.Error(codes.NotFound, "no such disk")
		}
		rec.bootDisk = start.Point.Disk
		rec.point = start.Point.Point
		rec.placed.Shape = proto.Clone(point.point.Shape).(*modelpb.Shape)
		rec.inside = proto.Clone(point.point.Inside).(*modelpb.Inside)
		rec.placed.From = proto.String(start.Point.Point)
	default:
		return nil, status.Error(codes.InvalidArgument, "nothing to start from")
	}

	rec.placed.Shape.Devices = req.Devices
	rec.runAt = time.Now().Add(s.f.Boot)
	s.f.machines[rec.placed.Id] = rec
	s.f.record("machine made " + name)
	return rec.placedNow(time.Now()), nil
}

func (s *machines) Get(ctx context.Context, req *machineserver.GetRequest) (*clusterserver.Placed, error) {
	s.f.mu.Lock()
	defer s.f.mu.Unlock()
	rec, ok := s.f.machines[req.Machine]
	if !ok || rec.removed {
		return nil, status.Error(codes.NotFound, "no such machine")
	}
	return rec.placedNow(time.Now()), nil
}

func (s *machines) List(ctx context.Context, req *machineserver.ListRequest) (*machineserver.ListAnswer, error) {
	s.f.mu.Lock()
	defer s.f.mu.Unlock()
	answer := &machineserver.ListAnswer{}
	for _, rec := range s.f.machines {
		if rec.removed {
			continue
		}
		if req.Matching != nil && !matches(rec.placed.Labels, req.Matching.Labels) {
			continue
		}
		answer.Machines = append(answer.Machines, rec.placedNow(time.Now()))
	}
	return answer, nil
}

func matches(have, want map[string]string) bool {
	for k, v := range want {
		if have[k] != v {
			return false
		}
	}
	return true
}

func (s *machines) Update(ctx context.Context, req *machineserver.UpdateRequest) (*clusterserver.Placed, error) {
	return s.Get(ctx, &machineserver.GetRequest{Machine: req.Machine})
}

func (s *machines) Remove(ctx context.Context, req *machineserver.RemoveRequest) (*machineserver.RemoveAnswer, error) {
	s.f.mu.Lock()
	defer s.f.mu.Unlock()
	rec, ok := s.f.machines[req.Machine]
	if !ok || rec.removed {
		return nil, status.Error(codes.NotFound, "no such machine")
	}
	rec.removed = true
	left := []string{rec.bootDisk}
	for _, device := range rec.devices {
		if block := device.GetBlock(); block != nil && block.Disk != "" && block.Disk != rec.bootDisk {
			left = append(left, block.Disk)
		}
	}
	s.f.record("machine removed " + rec.placed.Name)
	return &machineserver.RemoveAnswer{Removed: rec.placed.Id, Left: left}, nil
}

func (s *machines) Stop(ctx context.Context, req *machineserver.StopRequest) (*clusterserver.Wanted, error) {
	s.f.mu.Lock()
	defer s.f.mu.Unlock()
	rec, ok := s.f.machines[req.Machine]
	if !ok || rec.removed {
		return nil, status.Error(codes.NotFound, "no such machine")
	}
	rec.stopped = true
	return &clusterserver.Wanted{Machine: rec.placed.Id, Wanted: machinepb.Phase_PHASE_STOPPED}, nil
}

func (s *machines) Start(ctx context.Context, req *machineserver.StartRequest) (*clusterserver.Wanted, error) {
	s.f.mu.Lock()
	defer s.f.mu.Unlock()
	rec, ok := s.f.machines[req.Machine]
	if !ok || rec.removed {
		return nil, status.Error(codes.NotFound, "no such machine")
	}
	rec.stopped = false
	rec.runAt = time.Now().Add(s.f.Boot)
	return &clusterserver.Wanted{Machine: rec.placed.Id, Wanted: machinepb.Phase_PHASE_RUNNING}, nil
}

func (s *machines) Capture(ctx context.Context, req *machineserver.CaptureRequest) (*modelpb.Point, error) {
	s.f.mu.Lock()
	defer s.f.mu.Unlock()
	rec, ok := s.f.machines[req.Machine]
	if !ok || rec.removed {
		return nil, status.Error(codes.NotFound, "no such machine")
	}
	if rec.phase(time.Now()) != machinepb.Phase_PHASE_RUNNING {
		return nil, status.Error(codes.FailedPrecondition, "the machine is not running")
	}
	rec.captured++
	point := &modelpb.Point{
		Id:     s.f.id("pnt"),
		Of:     rec.placed.Id,
		Shape:  proto.Clone(rec.placed.Shape).(*modelpb.Shape),
		Disks:  []*modelpb.PointDisk{{Name: "boot", Disk: rec.bootDisk}},
		Ready:  true,
		Inside: proto.Clone(rec.inside).(*modelpb.Inside),
	}
	if req.Described != nil && req.Described.Name != nil {
		point.Name = *req.Described.Name
	}
	if req.Described != nil && req.Described.Labels != nil {
		point.Labels = req.Described.Labels.Labels
	}
	s.f.points[point.Id] = &pointRecord{point: point}
	s.f.record("point captured " + point.Name)
	return proto.Clone(point).(*modelpb.Point), nil
}

// ----------------------------------------------------------------- points

type points struct {
	pointserver.UnimplementedPointServer
	f *Fake
}

func (s *points) Get(ctx context.Context, req *pointserver.GetRequest) (*modelpb.Point, error) {
	s.f.mu.Lock()
	defer s.f.mu.Unlock()
	rec, ok := s.f.points[req.Point]
	if !ok {
		return nil, status.Error(codes.NotFound, "no such point")
	}
	return proto.Clone(rec.point).(*modelpb.Point), nil
}

func (s *points) List(ctx context.Context, req *pointserver.ListRequest) (*pointserver.ListAnswer, error) {
	s.f.mu.Lock()
	defer s.f.mu.Unlock()
	answer := &pointserver.ListAnswer{}
	for _, rec := range s.f.points {
		if req.Matching != nil && !matches(rec.point.Labels, req.Matching.Labels) {
			continue
		}
		if req.Of != nil && rec.point.Of != *req.Of {
			continue
		}
		answer.Points = append(answer.Points, proto.Clone(rec.point).(*modelpb.Point))
	}
	return answer, nil
}

func (s *points) Ready(ctx context.Context, req *pointserver.ReadyRequest) (*modelpb.Point, error) {
	return s.Get(ctx, &pointserver.GetRequest{Point: req.Point})
}

func (s *points) Remove(ctx context.Context, req *pointserver.RemoveRequest) (*pointserver.RemoveAnswer, error) {
	s.f.mu.Lock()
	defer s.f.mu.Unlock()
	if _, ok := s.f.points[req.Point]; !ok {
		return nil, status.Error(codes.NotFound, "no such point")
	}
	delete(s.f.points, req.Point)
	return &pointserver.RemoveAnswer{Removed: req.Point}, nil
}

func (s *points) Pin(ctx context.Context, req *pointserver.PinRequest) (*modelpb.Point, error) {
	s.f.mu.Lock()
	defer s.f.mu.Unlock()
	rec, ok := s.f.points[req.Point]
	if !ok {
		return nil, status.Error(codes.NotFound, "no such point")
	}
	s.f.record("point pinned " + rec.point.Name)
	return proto.Clone(rec.point).(*modelpb.Point), nil
}

func (s *points) Unpin(ctx context.Context, req *pointserver.UnpinRequest) (*modelpb.Point, error) {
	return s.Get(ctx, &pointserver.GetRequest{Point: req.Point})
}

// ----------------------------------------------------------------- inside

type inside struct {
	insideserver.UnimplementedInsideServer
	f *Fake
}

func (s *inside) Exec(stream grpc.BidiStreamingServer[insideserver.ExecRequest, insideserver.Written]) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	start := first.GetStart()
	if start == nil || start.Exec == nil || len(start.Exec.Command) == 0 {
		return status.Error(codes.InvalidArgument, "nothing to run")
	}

	s.f.mu.Lock()
	rec, ok := s.f.machines[start.Machine]
	running := ok && !rec.removed && rec.phase(time.Now()) == machinepb.Phase_PHASE_RUNNING
	s.f.mu.Unlock()
	if !ok || rec.removed {
		return status.Error(codes.NotFound, "no such machine")
	}
	if !running {
		return status.Error(codes.FailedPrecondition, "the machine is not running")
	}

	stdout, stderr, code := run(start.Exec.Command)
	if stdout != "" {
		if err := stream.Send(&insideserver.Written{
			Written: &insideserver.Written_Output{Output: []byte(stdout)},
		}); err != nil {
			return err
		}
	}
	if stderr != "" {
		if err := stream.Send(&insideserver.Written{
			Written: &insideserver.Written_Errors{Errors: []byte(stderr)},
		}); err != nil {
			return err
		}
	}
	return stream.Send(&insideserver.Written{
		Written: &insideserver.Written_Exited{Exited: &insideserver.Exited{
			Exited: &insideserver.Exited_Code{Code: int32(code)},
		}},
	})
}

// run is a shell enough for a test: echo, sleep, exit and a failure.
func run(command []string) (stdout, stderr string, code int) {
	if len(command) >= 3 && command[0] == "sh" && command[1] == "-c" {
		script := strings.TrimSpace(command[2])
		switch {
		case strings.HasPrefix(script, "echo "):
			return strings.TrimPrefix(script, "echo ") + "\n", "", 0
		case strings.HasPrefix(script, "sleep "):
			seconds, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(script, "sleep ")))
			if err != nil {
				return "", "sleep: bad duration\n", 1
			}
			time.Sleep(time.Duration(seconds) * time.Second)
			return "", "", 0
		case strings.HasPrefix(script, "exit "):
			n, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(script, "exit ")))
			if err != nil {
				return "", "exit: bad code\n", 1
			}
			return "", "", n
		case strings.HasPrefix(script, "fail"):
			return "", "it failed\n", 3
		default:
			return script + "\n", "", 0
		}
	}
	return strings.Join(command, " ") + "\n", "", 0
}
