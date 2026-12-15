package redistest

import (
	"net"
	"net/netip"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/redis/rueidis"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/redisx"
)

const ClusterNodes = 6

func StartCluster(t *testing.T) []string {
	t.Helper()
	testcontainers.SkipIfProviderIsNotHealthy(t)

	ports := freePorts(t, ClusterNodes)
	exposed := make([]string, 0, len(ports))
	bindings := network.PortMap{}
	addrs := make([]string, 0, len(ports))
	for _, p := range ports {
		exposed = append(exposed, p+"/tcp")
		bindings[network.MustParsePort(p+"/tcp")] = []network.PortBinding{
			{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: p},
		}
		addrs = append(addrs, "127.0.0.1:"+p)
	}

	ctr, err := testcontainers.GenericContainer(t.Context(), testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        Image,
			Entrypoint:   []string{"sh", "/start.sh"},
			Env:          map[string]string{"CLUSTER_PORTS": strings.Join(ports, " ")},
			ExposedPorts: exposed,
			Files: []testcontainers.ContainerFile{
				{HostFilePath: clusterScript(), ContainerFilePath: "/start.sh", FileMode: 0o755},
			},
			HostConfigModifier: func(hc *container.HostConfig) { hc.PortBindings = bindings },
			WaitingFor:         wait.ForLog("CLUSTER READY").WithStartupTimeout(time.Minute),
		},
		Started: true,
	})
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err)
	return addrs
}

func ClusterClient(t *testing.T) (rueidis.Client, []string) {
	t.Helper()
	addrs := StartCluster(t)
	client, err := redisx.New(t.Context(), redisx.Config{
		Addrs:       addrs[:1],
		DialTimeout: 2 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(client.Close)
	return client, addrs
}

func NodeClient(t *testing.T, addr string) rueidis.Client {
	t.Helper()
	client, err := rueidis.NewClient(rueidis.ClientOption{
		InitAddress:       []string{addr},
		ForceSingleClient: true,
		DisableCache:      true,
	})
	require.NoError(t, err)
	t.Cleanup(client.Close)
	return client
}

func clusterScript() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "..", "deploy", "redis-cluster", "start.sh")
}

func freePorts(t *testing.T, n int) []string {
	t.Helper()
	var lc net.ListenConfig
	listeners := make([]net.Listener, 0, n)
	ports := make([]string, 0, n)
	for range n {
		ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
		require.NoError(t, err)
		listeners = append(listeners, ln)
		ports = append(ports, strconv.Itoa(ln.Addr().(*net.TCPAddr).Port))
	}
	for _, ln := range listeners {
		require.NoError(t, ln.Close())
	}
	return ports
}
