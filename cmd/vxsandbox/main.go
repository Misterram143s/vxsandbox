// Command vxsandbox runs a warm pool of virtax machines and hands one to each
// task.
//
//	vxsandbox -api api.example.com -key "$VIRTAX_API_KEY" -pool 4 -image docker.io/library/busybox:1.37
//
// Then:
//
//	curl -s localhost:8080/v1/tasks -d '{"command":["sh","-c","echo hi"]}'
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"vxsandbox/internal/sandbox"
	"vxsandbox/internal/virtax"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "vxsandbox:", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		api         = flag.String("api", env("VIRTAX_API", ""), "the cluster's API: a name with https://, or a control node's address")
		key         = flag.String("key", env("VIRTAX_API_KEY", ""), "the API key from vx key create")
		ca          = flag.String("ca", env("VIRTAX_CA", ""), "the cluster's certificate authority, for a name the cluster serves itself")
		listen      = flag.String("listen", env("LISTEN", ":8080"), "the address this service listens on")
		image       = flag.String("image", env("IMAGE", "docker.io/library/busybox:1.37"), "the OCI image the template machine boots from")
		pool        = flag.Int("pool", envInt("POOL", 4), "how many clones to keep warm")
		cpus        = flag.Uint("cpus", uint(envInt("CPUS", 1)), "processors for each clone")
		memory      = flag.String("memory", env("MEMORY", "512MiB"), "memory for each clone, such as 512MiB or 1GiB")
		network     = flag.String("network", env("NETWORK", "vxsandbox"), "the name of the cluster network the clones join")
		egress      = flag.String("egress", env("EGRESS", "off"), "what a clone may reach outside its network: off, open, or allow=CIDR[:port/proto],...")
		prefix      = flag.String("prefix", env("PREFIX", "vxsb"), "the start of every name this service gives")
		bootTimeout = flag.Duration("boot-timeout", envDuration("BOOT_TIMEOUT", 2*time.Minute), "how long a machine may take to run")
		taskTimeout = flag.Duration("task-timeout", envDuration("TASK_TIMEOUT", 30*time.Second), "the default limit for one task's command")
		level       = flag.String("log-level", env("LOG_LEVEL", "info"), "debug, info, warn or error")
	)
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: levelOf(*level)}))
	slog.SetDefault(logger)

	memBytes, err := parseSize(*memory)
	if err != nil {
		return fmt.Errorf("memory: %w", err)
	}
	policy, err := parseEgress(*egress)
	if err != nil {
		return fmt.Errorf("egress: %w", err)
	}

	client, err := virtax.Dial(*api, *key, *ca)
	if err != nil {
		return err
	}
	defer client.Close()

	service := sandbox.New(sandbox.Config{
		Image:       *image,
		PoolSize:    *pool,
		CPUs:        uint32(*cpus),
		Memory:      memBytes,
		Network:     *network,
		Egress:      policy,
		Prefix:      *prefix,
		BootTimeout: *bootTimeout,
		TaskTimeout: *taskTimeout,
	}, client, logger)

	start, cancel := context.WithTimeout(context.Background(), *bootTimeout+2*time.Minute)
	defer cancel()
	if err := service.Start(start); err != nil {
		return err
	}

	server := &http.Server{
		Addr:              *listen,
		Handler:           sandbox.LogRequests(logger, service.Handler()),
		ReadHeaderTimeout: 10 * time.Second,
	}

	signals, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	served := make(chan error, 1)
	go func() {
		logger.Info("listening", "address", *listen, "pool", *pool, "image", *image)
		served <- server.ListenAndServe()
	}()

	select {
	case err := <-served:
		if err != nil && err != http.ErrServerClosed {
			return err
		}
	case <-signals.Done():
		logger.Info("closing: removing the pool")
	}

	shutdown, cancelShutdown := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancelShutdown()
	_ = server.Shutdown(shutdown)
	if err := service.Close(shutdown); err != nil {
		logger.Warn("the pool was not removed cleanly", "why", err)
	}
	return nil
}

// parseSize reads 512MiB, 1GiB, 512M or a plain number of bytes.
func parseSize(text string) (uint64, error) {
	trimmed := strings.TrimSpace(text)
	upper := strings.ToUpper(trimmed)
	for _, unit := range []struct {
		suffix string
		factor uint64
	}{
		{"GIB", 1 << 30}, {"MIB", 1 << 20}, {"KIB", 1 << 10},
		{"GB", 1000 * 1000 * 1000}, {"MB", 1000 * 1000}, {"KB", 1000},
		{"G", 1 << 30}, {"M", 1 << 20}, {"K", 1 << 10},
	} {
		if strings.HasSuffix(upper, unit.suffix) {
			number := strings.TrimSpace(strings.TrimSuffix(upper, unit.suffix))
			value, err := strconv.ParseFloat(number, 64)
			if err != nil {
				return 0, fmt.Errorf("%q is not a size", text)
			}
			return uint64(value * float64(unit.factor)), nil
		}
	}
	value, err := strconv.ParseUint(upper, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%q is not a size", text)
	}
	return value, nil
}

// parseEgress reads off, open, or allow=CIDR[:port/proto] joined by commas.
func parseEgress(text string) (virtax.Egress, error) {
	switch strings.TrimSpace(text) {
	case "", "off":
		return virtax.Egress{}, nil
	case "open":
		return virtax.Egress{Everything: true}, nil
	}
	rest, ok := strings.CutPrefix(strings.TrimSpace(text), "allow=")
	if !ok {
		return virtax.Egress{}, fmt.Errorf("say off, open or allow=CIDR[:port/proto],... not %q", text)
	}
	var policy virtax.Egress
	for _, entry := range strings.Split(rest, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		rule := virtax.Rule{To: entry, Protocol: virtax.ProtocolTCP}
		if cidr, port, ok := strings.Cut(entry, ":"); ok {
			rule.To = cidr
			number, err := strconv.ParseUint(port, 10, 32)
			if err != nil {
				return virtax.Egress{}, fmt.Errorf("%q is not a port", port)
			}
			rule.Ports = virtax.Port(uint32(number))
		}
		policy.Allow = append(policy.Allow, rule)
	}
	return policy, nil
}

func env(name, fallback string) string {
	if value, ok := os.LookupEnv(name); ok && value != "" {
		return value
	}
	return fallback
}

func envInt(name string, fallback int) int {
	if value, ok := os.LookupEnv(name); ok && value != "" {
		if number, err := strconv.Atoi(value); err == nil {
			return number
		}
	}
	return fallback
}

func envDuration(name string, fallback time.Duration) time.Duration {
	if value, ok := os.LookupEnv(name); ok && value != "" {
		if duration, err := time.ParseDuration(value); err == nil {
			return duration
		}
	}
	return fallback
}

func levelOf(text string) slog.Level {
	switch strings.ToLower(text) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}
