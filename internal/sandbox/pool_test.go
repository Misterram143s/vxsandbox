package sandbox_test

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	modelpb "vxsandbox/internal/api/virtax/machine/model"
	"vxsandbox/internal/fake"
	"vxsandbox/internal/sandbox"
	"vxsandbox/internal/virtax"
)

// start brings up a fake cluster and a service on it.
func start(t *testing.T, cfg sandbox.Config) (*fake.Fake, *sandbox.Service, func()) {
	t.Helper()

	cluster, address, server, err := fake.Listen()
	if err != nil {
		t.Fatalf("start the fake cluster: %v", err)
	}
	client, err := virtax.Dial(address, "test-key", "")
	if err != nil {
		server.Stop()
		t.Fatalf("reach the fake cluster: %v", err)
	}

	if cfg.Image == "" {
		cfg.Image = "docker.io/library/busybox:1.37"
	}
	if cfg.PoolSize == 0 {
		cfg.PoolSize = 1
	}
	if cfg.Network == "" {
		cfg.Network = "vxsandbox"
	}
	if cfg.CPUs == 0 {
		cfg.CPUs = 1
	}
	if cfg.Memory == 0 {
		cfg.Memory = 512 << 20
	}
	if cfg.BootTimeout == 0 {
		cfg.BootTimeout = 5 * time.Second
	}
	if cfg.TaskTimeout == 0 {
		cfg.TaskTimeout = 5 * time.Second
	}
	if cfg.Prefix == "" {
		cfg.Prefix = "vxsb"
	}

	service := sandbox.New(cfg, client, slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := service.Start(ctx); err != nil {
		server.Stop()
		t.Fatalf("start the service: %v", err)
	}

	stop := func() {
		closing, cancelClosing := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancelClosing()
		_ = service.Close(closing)
		_ = client.Close()
		server.Stop()
	}
	return cluster, service, stop
}

// waitForReady waits until the pool has this many clones ready.
func waitForReady(t *testing.T, service *sandbox.Service, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		answer := httptest.NewRecorder()
		service.Handler().ServeHTTP(answer, httptest.NewRequest(http.MethodGet, "/v1/pool", nil))
		var pool struct {
			Ready int `json:"ready"`
		}
		if err := json.Unmarshal(answer.Body.Bytes(), &pool); err == nil && pool.Ready >= want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("the pool never had %d clones ready", want)
}

func TestTasksRunInClonesAndTheClonesGo(t *testing.T) {
	cluster, service, stop := start(t, sandbox.Config{PoolSize: 2})
	defer stop()

	waitForReady(t, service, 2)

	var wg sync.WaitGroup
	results := make([]*sandbox.TaskResult, 5)
	errs := make([]error, 5)
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i], errs[i] = service.RunTask(context.Background(),
				[]string{"sh", "-c", fmt.Sprintf("echo task-%d", i)}, 5*time.Second)
		}(i)
	}
	wg.Wait()

	for i := 0; i < 5; i++ {
		if errs[i] != nil {
			t.Fatalf("task %d failed: %v", i, errs[i])
		}
		if want := fmt.Sprintf("task-%d\n", i); results[i].Stdout != want {
			t.Errorf("task %d said %q, want %q", i, results[i].Stdout, want)
		}
		if results[i].Exit != 0 {
			t.Errorf("task %d exited %d", i, results[i].Exit)
		}
	}

	// The clones the tasks used are gone, and the pool is warm again: two
	// machines, and three disks, the template's and the two clones'.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(cluster.MachinesLeft()) == 2 && len(cluster.DisksLeft()) == 3 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("machines left: %v, disks left: %v, want 2 machines and 3 disks", cluster.MachinesLeft(), cluster.DisksLeft())
}

func TestTheTemplateIsReused(t *testing.T) {
	cluster := fake.New()
	address, server, err := cluster.Start()
	if err != nil {
		t.Fatalf("start the fake cluster: %v", err)
	}
	defer server.Stop()

	cfg := sandbox.Config{
		Image:       "docker.io/library/busybox:1.37",
		PoolSize:    1,
		CPUs:        1,
		Memory:      512 << 20,
		Network:     "vxsandbox",
		Prefix:      "vxsb",
		BootTimeout: 5 * time.Second,
		TaskTimeout: 5 * time.Second,
	}

	run := func() *sandbox.Service {
		t.Helper()
		client, err := virtax.Dial(address, "test-key", "")
		if err != nil {
			t.Fatalf("reach the fake cluster: %v", err)
		}
		service := sandbox.New(cfg, client, nil)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := service.Start(ctx); err != nil {
			t.Fatalf("start the service: %v", err)
		}
		return service
	}

	first := run()
	waitForReady(t, first, 1)
	closing, cancelClosing := context.WithTimeout(context.Background(), 10*time.Second)
	if err := first.Close(closing); err != nil {
		t.Fatalf("close the first run: %v", err)
	}
	cancelClosing()

	if got := len(cluster.Points()); got != 1 {
		t.Fatalf("the first run made %d points, want 1", got)
	}

	second := run()
	defer func() {
		closing, cancelClosing := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancelClosing()
		_ = second.Close(closing)
	}()

	if got := len(cluster.Points()); got != 1 {
		t.Fatalf("a second run made another point: %d in all, want 1", got)
	}
}

func TestWhatAnEarlierRunLeftIsRemoved(t *testing.T) {
	cluster := fake.New()
	address, server, err := cluster.Start()
	if err != nil {
		t.Fatalf("start the fake cluster: %v", err)
	}
	defer server.Stop()

	client, err := virtax.Dial(address, "test-key", "")
	if err != nil {
		t.Fatalf("reach the fake cluster: %v", err)
	}
	defer client.Close()

	// A clone an earlier run left behind, with the labels this service uses.
	ctx := context.Background()
	network, err := client.EnsureNetwork(ctx, "vxsandbox")
	if err != nil {
		t.Fatalf("make the network: %v", err)
	}
	disk, err := client.DiskFromImage(ctx, "docker.io/library/busybox:1.37", "left-behind", virtax.Labels{"app": "vxsandbox", "role": "clone"})
	if err != nil {
		t.Fatalf("make the disk: %v", err)
	}
	if _, err := client.StartFromImage(ctx, disk, virtax.MachineSpec{
		Name:    "vxsb-left",
		Labels:  virtax.Labels{"app": "vxsandbox", "role": "clone"},
		CPUs:    1,
		Memory:  512 << 20,
		Network: network,
		Command: []string{"sh", "-c", "sleep 3600"},
	}); err != nil {
		t.Fatalf("start the machine: %v", err)
	}

	service := sandbox.New(sandbox.Config{
		Image:       "docker.io/library/busybox:1.37",
		PoolSize:    1,
		CPUs:        1,
		Memory:      512 << 20,
		Network:     "vxsandbox",
		Prefix:      "vxsb",
		BootTimeout: 5 * time.Second,
		TaskTimeout: 5 * time.Second,
	}, client, nil)

	startCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := service.Start(startCtx); err != nil {
		t.Fatalf("start the service: %v", err)
	}
	defer func() {
		closing, cancelClosing := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancelClosing()
		_ = service.Close(closing)
	}()

	if cluster.MachineByName("vxsb-left") != nil {
		t.Fatal("the machine an earlier run left is still there")
	}
}

func TestACloneReachesNothingWhenEgressIsOff(t *testing.T) {
	cluster, service, stop := start(t, sandbox.Config{PoolSize: 1})
	defer stop()
	waitForReady(t, service, 1)

	machines := cluster.MachinesLeft()
	if len(machines) != 1 {
		t.Fatalf("%d machines, want the one clone", len(machines))
	}
	devices := cluster.MachineDevices(machines[0])
	if len(devices) != 1 || devices[0].GetNet() == nil {
		t.Fatalf("the clone has no net device: %v", devices)
	}
	egress := devices[0].GetNet().Egress
	if egress.GetEverything() {
		t.Fatal("the clone may reach everything, and the policy is off")
	}
	rules := egress.GetRules().GetRules()
	if len(rules) != 2 {
		t.Fatalf("%d egress rules, want the two deny catch-alls: %v", len(rules), rules)
	}
	for _, rule := range rules {
		if rule.Action != modelpb.Rule_ACTION_DENY {
			t.Errorf("rule %q is %v, want deny", rule.To, rule.Action)
		}
	}
}

func TestACloneReachesEverythingWhenEgressIsOpen(t *testing.T) {
	cluster, service, stop := start(t, sandbox.Config{PoolSize: 1, Egress: virtax.Egress{Everything: true}})
	defer stop()
	waitForReady(t, service, 1)

	machines := cluster.MachinesLeft()
	devices := cluster.MachineDevices(machines[0])
	if !devices[0].GetNet().Egress.GetEverything() {
		t.Fatal("the clone may not reach everything, and the policy is open")
	}
}

func TestTheExitCodeComesBack(t *testing.T) {
	_, service, stop := start(t, sandbox.Config{PoolSize: 1})
	defer stop()
	waitForReady(t, service, 1)

	result, err := service.RunTask(context.Background(), []string{"sh", "-c", "exit 7"}, 5*time.Second)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if result.Exit != 7 {
		t.Fatalf("exit %d, want 7", result.Exit)
	}
}

func TestTheMetricsAndThePoolArePublished(t *testing.T) {
	_, service, stop := start(t, sandbox.Config{PoolSize: 1})
	defer stop()
	waitForReady(t, service, 1)

	if _, err := service.RunTask(context.Background(), []string{"sh", "-c", "echo hi"}, 5*time.Second); err != nil {
		t.Fatalf("run: %v", err)
	}

	answer := httptest.NewRecorder()
	service.Handler().ServeHTTP(answer, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := answer.Body.String()
	for _, want := range []string{"vxsandbox_pool_size 1", `vxsandbox_tasks_total{result="ok"} 1`, "vxsandbox_clone_start_seconds"} {
		if !strings.Contains(body, want) {
			t.Errorf("the metrics do not carry %q:\n%s", want, body)
		}
	}
}

func TestATaskWithoutACommandIsRefused(t *testing.T) {
	_, service, stop := start(t, sandbox.Config{PoolSize: 1})
	defer stop()

	answer := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/v1/tasks", strings.NewReader(`{"command":[]}`))
	service.Handler().ServeHTTP(answer, request)
	if answer.Code != http.StatusBadRequest {
		t.Fatalf("answered %d, want 400", answer.Code)
	}
}
