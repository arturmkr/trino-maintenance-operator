package jobclient

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"math"
	"os"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/arturmkr/trino-maintenance-operator/api/v1alpha1"
)

func Command(ctx context.Context, scheme *runtime.Scheme, args []string) error {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	namespace := flags.String("namespace", "", "TrinoCluster namespace")
	spec := api.TrinoMaintenanceSpec{JobUID: types.UID(os.Getenv("JOB_UID")), Action: api.ActionResume}
	flags.StringVar(&spec.ClusterName, "cluster", "", "TrinoCluster name")
	var idle time.Duration
	if args[0] == "drain" {
		spec.Action = api.ActionDrain
		flags.DurationVar(&idle, "idle-timeout", 10*time.Minute, "Time to verify idle after observing OFF")
	}
	timeout := flags.Duration("timeout", 30*time.Minute, "Total time to wait, including Gateway contention")
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	if flags.NArg() != 0 || *timeout <= 0 {
		return errors.New("expected flags only and a positive timeout")
	}
	if spec.Action == api.ActionDrain {
		if idle < time.Second || idle%time.Second != 0 || idle/time.Second > math.MaxInt32 {
			return errors.New("idle-timeout must be a positive whole number of seconds")
		}
		spec.IdleTimeoutSeconds = int32(idle / time.Second)
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return err
	}
	cfg.Timeout = 30 * time.Second
	kube, err := client.NewWithWatch(cfg, client.Options{Scheme: scheme})
	if err != nil {
		return err
	}
	return Run(ctx, kube, *namespace, spec)
}
