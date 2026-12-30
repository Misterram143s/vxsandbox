// Package virtax is a small Go client for the virtax control API.
//
// It covers the calls this sandbox service needs: networks, disks made from an
// OCI image, machines started from an image or from a point, points (snapshots
// with memory), and running a command inside a machine.
//
// The Go packages under internal/api are generated from the virtax release's
// own protos (see proto/ and README.md). The control API is documented at
// https://docs.virtax.dev/reference/api.
package virtax

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	clusterpb "vxsandbox/internal/api/virtax/cluster/cluster"
	ctrldisk "vxsandbox/internal/api/virtax/control/disk"
	ctrlinside "vxsandbox/internal/api/virtax/control/inside"
	ctrlmachine "vxsandbox/internal/api/virtax/control/machine"
	ctrlnetwork "vxsandbox/internal/api/virtax/control/network"
	ctrlpoint "vxsandbox/internal/api/virtax/control/point"
	machinepb "vxsandbox/internal/api/virtax/machine/machine"
	modelpb "vxsandbox/internal/api/virtax/machine/model"
)

// Client talks to one cluster's control API.
type Client struct {
	conn *grpc.ClientConn

	machines ctrlmachine.MachineClient
	disks    ctrldisk.DiskClient
	points   ctrlpoint.PointClient
	networks ctrlnetwork.NetworkClient
	inside   ctrlinside.InsideClient
}

type tokenAuth struct{ key string }

func (t tokenAuth) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + t.key}, nil
}

// The key travels over TLS when the API is reached by name, and over the
// cluster's own network without it, which is how vx and the SDKs do it too.
func (t tokenAuth) RequireTransportSecurity() bool { return false }

// Dial reaches the API the way the docs describe: https://name for an ingress
// node with TLS, or a bare address of a control node on port 7400.
func Dial(api, key, caFile string) (*Client, error) {
	if api == "" {
		return nil, errors.New("no API address: set VIRTAX_API")
	}

	var (
		target string
		creds  credentials.TransportCredentials
	)
	if rest, ok := strings.CutPrefix(api, "https://"); ok {
		target = withDefaultPort(strings.TrimSuffix(rest, "/"), "443")
		cfg := &tls.Config{MinVersion: tls.VersionTLS12}
		if caFile != "" {
			// A cluster whose certificate comes from its own authority: the
			// installer leaves that authority in .virtax-state/ca.pem.
			pool, err := loadCA(caFile)
			if err != nil {
				return nil, err
			}
			cfg.RootCAs = pool
		}
		creds = credentials.NewTLS(cfg)
	} else {
		target = withDefaultPort(strings.TrimSuffix(api, "/"), "7400")
		creds = insecure.NewCredentials()
	}

	conn, err := grpc.NewClient(target,
		grpc.WithTransportCredentials(creds),
		grpc.WithPerRPCCredentials(tokenAuth{key: key}),
	)
	if err != nil {
		return nil, fmt.Errorf("reach %s: %w", target, err)
	}

	return &Client{
		conn:     conn,
		machines: ctrlmachine.NewMachineClient(conn),
		disks:    ctrldisk.NewDiskClient(conn),
		points:   ctrlpoint.NewPointClient(conn),
		networks: ctrlnetwork.NewNetworkClient(conn),
		inside:   ctrlinside.NewInsideClient(conn),
	}, nil
}

func loadCA(path string) (*x509.CertPool, error) {
	pem, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("%s holds no certificate", path)
	}
	return pool, nil
}

func withDefaultPort(hostport, port string) string {
	if _, _, err := net.SplitHostPort(hostport); err == nil {
		return hostport
	}
	return net.JoinHostPort(strings.Trim(hostport, "[]"), port)
}

// Close ends the connection.
func (c *Client) Close() error { return c.conn.Close() }

// Labels are put on everything this service makes, so a restart can find what
// it made and clean up after a crash.
type Labels map[string]string

func described(name string, labels Labels) *modelpb.Described {
	d := &modelpb.Described{Name: proto.String(name)}
	if len(labels) > 0 {
		values := make(map[string]string, len(labels))
		for k, v := range labels {
			values[k] = v
		}
		d.Labels = &modelpb.Labels{Labels: values}
	}
	return d
}

// EnsureNetwork returns the id of the network with this name, making it when
// it does not exist. A network of the cluster's own reaches nothing outside.
func (c *Client) EnsureNetwork(ctx context.Context, name string) (string, error) {
	list, err := c.networks.List(ctx, &ctrlnetwork.ListRequest{
		Matching: &modelpb.Matching{Name: proto.String(name)},
	})
	if err != nil {
		return "", fmt.Errorf("list networks: %w", err)
	}
	for _, n := range list.Networks {
		if n.Name == name {
			return n.Id, nil
		}
	}
	made, err := c.networks.Create(ctx, &ctrlnetwork.CreateRequest{
		Described: described(name, nil),
	})
	if err != nil {
		return "", fmt.Errorf("make network %q: %w", name, err)
	}
	return made.Id, nil
}

// DiskFromImage makes a disk out of a container image and waits until it is
// ready to boot.
func (c *Client) DiskFromImage(ctx context.Context, image, name string, labels Labels) (string, error) {
	made, err := c.disks.FromImage(ctx, &ctrldisk.FromImageRequest{
		Image:     image,
		Described: described(name, labels),
	})
	if err != nil {
		return "", fmt.Errorf("make disk from %s: %w", image, err)
	}
	if _, err := c.WaitDiskReady(ctx, made.Id); err != nil {
		return made.Id, err
	}
	return made.Id, nil
}

// WaitDiskReady holds the call open until the disk is ready, or says why it
// can never be.
func (c *Client) WaitDiskReady(ctx context.Context, disk string) (*modelpb.Disk, error) {
	ready, err := c.disks.Ready(ctx, &ctrldisk.ReadyRequest{Disk: disk})
	if err != nil {
		return nil, fmt.Errorf("wait for disk %s: %w", disk, err)
	}
	if ready.Failed != nil && *ready.Failed != "" {
		return ready, fmt.Errorf("disk %s can never be ready: %s", disk, *ready.Failed)
	}
	return ready, nil
}

// CopyDisk copies a disk: copy-on-write, so a clone costs nothing until it
// writes.
func (c *Client) CopyDisk(ctx context.Context, disk, name string, labels Labels) (string, error) {
	made, err := c.disks.Copy(ctx, &ctrldisk.CopyRequest{
		Disk:      disk,
		Described: described(name, labels),
	})
	if err != nil {
		return "", fmt.Errorf("copy disk %s: %w", disk, err)
	}
	if _, err := c.WaitDiskReady(ctx, made.Id); err != nil {
		return made.Id, err
	}
	return made.Id, nil
}

// RemoveDisk removes a disk, and says nothing when it is already gone.
func (c *Client) RemoveDisk(ctx context.Context, disk string) error {
	_, err := c.disks.Remove(ctx, &ctrldisk.RemoveRequest{Disk: disk})
	if err != nil && status.Code(err) != codes.NotFound {
		return fmt.Errorf("remove disk %s: %w", disk, err)
	}
	return nil
}

// Egress is what a machine may reach outside its network.
type Egress struct {
	// Everything lets a machine reach anything.
	Everything bool
	// Allow lists the destinations a machine may reach. Anything else is
	// denied, because virtax lets traffic through when no rule matches: an
	// allow list without a deny after it is not an allow list.
	Allow []Rule
}

// Protocols an egress rule can name.
const (
	ProtocolTCP  = modelpb.Rule_PROTOCOL_TCP
	ProtocolUDP  = modelpb.Rule_PROTOCOL_UDP
	ProtocolICMP = modelpb.Rule_PROTOCOL_ICMP
)

// Port makes a rule that names one port.
func Port(number uint32) []*modelpb.PortOrRange {
	return []*modelpb.PortOrRange{{PortOrRange: &modelpb.PortOrRange_Port{Port: number}}}
}

// Rule is one egress rule.
type Rule struct {
	To       string
	Protocol modelpb.Rule_Protocol
	Ports    []*modelpb.PortOrRange
}

// proto turns the caller's policy into the device's egress.
func (e Egress) proto() *modelpb.Egress {
	if e.Everything {
		return &modelpb.Egress{Egress: &modelpb.Egress_Everything{Everything: true}}
	}
	rules := make([]*modelpb.Rule, 0, len(e.Allow)+2)
	for _, r := range e.Allow {
		protocol := r.Protocol
		rules = append(rules, &modelpb.Rule{
			Action:   modelpb.Rule_ACTION_ALLOW,
			To:       r.To,
			Protocol: &protocol,
			Ports:    r.Ports,
		})
	}
	// The deny that makes the list a list.
	for _, cidr := range []string{"0.0.0.0/0", "::/0"} {
		rules = append(rules, &modelpb.Rule{
			Action: modelpb.Rule_ACTION_DENY,
			To:     cidr,
		})
	}
	return &modelpb.Egress{Egress: &modelpb.Egress_Rules{
		Rules: &modelpb.Rules{Rules: rules},
	}}
}

// MachineSpec is what to start.
type MachineSpec struct {
	Name    string
	Labels  Labels
	CPUs    uint32
	Memory  uint64
	Network string
	// Command is what the machine runs, in place of the image's own command
	// and arguments: the words after `--` in `vx machine create`.
	Command []string
	Egress  Egress
}

// Machine is a machine the cluster has placed.
type Machine struct {
	ID    string
	Phase machinepb.Phase
	On    string
}

// StartFromImage makes a machine that boots from a disk.
func (c *Client) StartFromImage(ctx context.Context, disk string, spec MachineSpec) (*Machine, error) {
	start := &modelpb.Start{From: &modelpb.Start_Oci{Oci: &modelpb.FromOci{
		Disk:   disk,
		Size:   &modelpb.Size{Cpus: spec.CPUs, Memory: spec.Memory},
		Inside: &modelpb.Inside{Run: &modelpb.Run{Command: spec.Command}},
	}}}
	return c.create(ctx, start, spec)
}

// StartFromPoint starts a machine from a point: a clone of the machine the
// point was captured from, its memory included, which is why it is usable at
// once. The clone needs a boot disk of its own, a copy of the point's.
func (c *Client) StartFromPoint(ctx context.Context, point, disk string, spec MachineSpec) (*Machine, error) {
	start := &modelpb.Start{From: &modelpb.Start_Point{Point: &modelpb.FromPoint{
		Point: point,
		Disk:  disk,
	}}}
	return c.create(ctx, start, spec)
}

func (c *Client) create(ctx context.Context, start *modelpb.Start, spec MachineSpec) (*Machine, error) {
	placed, err := c.machines.Create(ctx, &ctrlmachine.CreateRequest{
		Start:     start,
		Described: described(spec.Name, spec.Labels),
		Devices: []*modelpb.Device{{
			Kind: &modelpb.Device_Net{Net: &modelpb.NetDevice{
				Name:    "eth0",
				Network: spec.Network,
				Egress:  spec.Egress.proto(),
			}},
		}},
	})
	if err != nil {
		return nil, fmt.Errorf("start machine %q: %w", spec.Name, err)
	}
	m := &Machine{ID: placed.Id, Phase: placed.Phase}
	if placed.On != nil {
		m.On = *placed.On
	}
	return m, nil
}

// WaitRunning waits until the machine runs, or says why it never will.
func (c *Client) WaitRunning(ctx context.Context, machine string, every time.Duration) (*Machine, error) {
	if every <= 0 {
		every = 100 * time.Millisecond
	}
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		placed, err := c.machines.Get(ctx, &ctrlmachine.GetRequest{Machine: machine})
		if err != nil {
			return nil, fmt.Errorf("read machine %s: %w", machine, err)
		}
		m := &Machine{ID: placed.Id, Phase: placed.Phase}
		if placed.On != nil {
			m.On = *placed.On
		}
		switch placed.Phase {
		case machinepb.Phase_PHASE_RUNNING:
			return m, nil
		case machinepb.Phase_PHASE_STOPPED:
			// A machine that was never wanted running, or that ended, is not
			// coming.
			if placed.Wanted == machinepb.Phase_PHASE_STOPPED {
				return m, fmt.Errorf("machine %s stopped instead of running: %s", machine, why(placed))
			}
		}
		select {
		case <-ctx.Done():
			return m, fmt.Errorf("machine %s did not run in time: %w", machine, ctx.Err())
		case <-ticker.C:
		}
	}
}

func why(placed *clusterpb.Placed) string {
	if placed.Waiting != nil && *placed.Waiting != "" {
		return "waiting for " + *placed.Waiting
	}
	if placed.CalledOff != nil {
		return "called off: " + placed.CalledOff.Why
	}
	return "no reason given"
}

// Capture takes a point of a running machine and waits until it is ready to
// start machines from.
func (c *Client) Capture(ctx context.Context, machine, name string, labels Labels) (*modelpb.Point, error) {
	point, err := c.machines.Capture(ctx, &ctrlmachine.CaptureRequest{
		Machine:   machine,
		Described: described(name, labels),
	})
	if err != nil {
		return nil, fmt.Errorf("capture machine %s: %w", machine, err)
	}
	ready, err := c.points.Ready(ctx, &ctrlpoint.ReadyRequest{Point: point.Id})
	if err != nil {
		return point, fmt.Errorf("wait for point %s: %w", point.Id, err)
	}
	if ready.Failed != nil && *ready.Failed != "" {
		return ready, fmt.Errorf("point %s can never be ready: %s", point.Id, *ready.Failed)
	}
	return ready, nil
}

// PinPoint keeps the point on every worker, so a clone starts warm wherever it
// is placed. A cluster of one worker does not need it; one that cannot pin it
// says so, and the point is still usable.
func (c *Client) PinPoint(ctx context.Context, point string) error {
	if _, err := c.points.Pin(ctx, &ctrlpoint.PinRequest{Point: point}); err != nil {
		return fmt.Errorf("pin point %s: %w", point, err)
	}
	return nil
}

// FindPoint looks for a point with these labels, so a restart reuses the
// template it made instead of capturing another.
func (c *Client) FindPoint(ctx context.Context, labels Labels) (*modelpb.Point, error) {
	values := make(map[string]string, len(labels))
	for k, v := range labels {
		values[k] = v
	}
	list, err := c.points.List(ctx, &ctrlpoint.ListRequest{
		Matching: &modelpb.Matching{Labels: values},
	})
	if err != nil {
		return nil, fmt.Errorf("list points: %w", err)
	}
	for _, p := range list.Points {
		if p.Ready && matches(p.Labels, values) {
			return p, nil
		}
	}
	return nil, nil
}

// FindMachines lists the machines carrying these labels.
func (c *Client) FindMachines(ctx context.Context, labels Labels) ([]*clusterpb.Placed, error) {
	values := make(map[string]string, len(labels))
	for k, v := range labels {
		values[k] = v
	}
	list, err := c.machines.List(ctx, &ctrlmachine.ListRequest{
		Matching: &modelpb.Matching{Labels: values},
	})
	if err != nil {
		return nil, fmt.Errorf("list machines: %w", err)
	}
	out := make([]*clusterpb.Placed, 0, len(list.Machines))
	for _, m := range list.Machines {
		if matches(m.Labels, values) {
			out = append(out, m)
		}
	}
	return out, nil
}

func matches(have, want map[string]string) bool {
	for k, v := range want {
		if have[k] != v {
			return false
		}
	}
	return true
}

// RemoveMachine stops a machine and removes it, then removes the disks it had,
// which stay behind otherwise.
func (c *Client) RemoveMachine(ctx context.Context, machine string) ([]string, error) {
	_, err := c.machines.Stop(ctx, &ctrlmachine.StopRequest{Machine: machine, Force: proto.Bool(true)})
	if err != nil && status.Code(err) != codes.NotFound && status.Code(err) != codes.FailedPrecondition {
		return nil, fmt.Errorf("stop machine %s: %w", machine, err)
	}
	// A machine the cluster has just captured a point of, or is still stopping,
	// refuses to go for a moment: ask again rather than leave it behind.
	var answer *ctrlmachine.RemoveAnswer
	for attempt := 0; attempt < 10; attempt++ {
		answer, err = c.machines.Remove(ctx, &ctrlmachine.RemoveRequest{Machine: machine})
		if err == nil {
			return answer.Left, nil
		}
		switch status.Code(err) {
		case codes.NotFound:
			return nil, nil
		case codes.FailedPrecondition:
			select {
			case <-ctx.Done():
				return nil, fmt.Errorf("remove machine %s: %w", machine, err)
			case <-time.After(300 * time.Millisecond):
			}
		default:
			return nil, fmt.Errorf("remove machine %s: %w", machine, err)
		}
	}
	return nil, fmt.Errorf("remove machine %s: it would not go: %w", machine, err)
}

// Result is what a command in a machine said.
type Result struct {
	Stdout string
	Stderr string
	Code   int
	Signal string
}

// Exec runs a command in an oci machine and returns what it wrote.
func (c *Client) Exec(ctx context.Context, machine string, command []string, timeout time.Duration) (*Result, error) {
	call, err := c.inside.Exec(ctx)
	if err != nil {
		return nil, fmt.Errorf("exec in %s: %w", machine, err)
	}
	exec := &ctrlinside.Exec{Command: command}
	if timeout > 0 {
		exec.Timeout = proto.Uint64(uint64(timeout / time.Second))
	}
	if err := call.Send(&ctrlinside.ExecRequest{
		Request: &ctrlinside.ExecRequest_Start{Start: &ctrlinside.ExecStart{
			Machine: machine,
			Exec:    exec,
		}},
	}); err != nil {
		return nil, fmt.Errorf("exec in %s: %w", machine, err)
	}
	if err := call.CloseSend(); err != nil {
		return nil, fmt.Errorf("exec in %s: %w", machine, err)
	}

	result := &Result{}
	var out, errs strings.Builder
	for {
		written, err := call.Recv()
		if errors.Is(err, io.EOF) {
			result.Stdout = out.String()
			result.Stderr = errs.String()
			return result, nil
		}
		if err != nil {
			return result, fmt.Errorf("exec in %s: %w", machine, err)
		}
		switch w := written.Written.(type) {
		case *ctrlinside.Written_Output:
			out.Write(w.Output)
		case *ctrlinside.Written_Errors:
			errs.Write(w.Errors)
		case *ctrlinside.Written_Exited:
			switch ended := w.Exited.Exited.(type) {
			case *ctrlinside.Exited_Code:
				result.Code = int(ended.Code)
			case *ctrlinside.Exited_Signal:
				result.Signal = ended.Signal
				result.Code = -1
			}
			result.Stdout = out.String()
			result.Stderr = errs.String()
			return result, nil
		}
	}
}
