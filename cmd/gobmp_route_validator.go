package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/golang/glog"
	"github.com/sbezverk/tools"
	statsserver "github.com/sbezverk/tools/stats_server"

	afisafiprocessor "github.com/sbezverk/gobmp-route-validator/pkg/afisafi_processor"
	unicastip "github.com/sbezverk/gobmp-route-validator/pkg/afisafi_processor/unicast_ip"
	"github.com/sbezverk/gobmp-route-validator/pkg/aspa"
	commontypes "github.com/sbezverk/gobmp-route-validator/pkg/common_types"
	"github.com/sbezverk/gobmp-route-validator/pkg/kafka_consumer"
	"github.com/sbezverk/gobmp-route-validator/pkg/kafka_producer"
	"github.com/sbezverk/gobmp-route-validator/pkg/rpki"
	"github.com/sbezverk/gobmp-route-validator/pkg/snapshot"
	"github.com/sbezverk/gobmp-route-validator/pkg/validator"
	gobmptopics "github.com/sbezverk/gobmp/pkg/kafka"
)

var (
	kafkaAddr                string
	rpkiEnabled              bool
	rpkiURL                  string
	rpkiUseURL               bool
	rpkiFile                 string
	aspaEnabled              bool
	aspaURL                  string
	aspaFile                 string
	aspaUseURL               bool
	statsSrvAddr             string
	syntheticAS              int
	isSyntheticSrc           bool
	localRouteRole           string
	peerRouteRole            string
	peerRoleCfg              string
	allowExpiredFileSnapshot bool
)

const statsStartupCheckTimeout = 250 * time.Millisecond

func init() {
	flag.StringVar(&kafkaAddr, "kafka", "127.0.0.1:9092", "Kafka server address (default: 127.0.0.1:9092)")
	flag.BoolVar(&rpkiEnabled, "rpki", true, "Enable RPKI validation (default: true)")
	flag.BoolVar(&aspaEnabled, "aspa", true, "Enable ASPA validation (default: true)")
	flag.StringVar(&aspaURL, "aspa-url", "https://rpki-validator.ripe.net/json?exclude=routeOrigins&exclude=routerKeys", "Comma separated Routinator JSON URLs with ASPA data")
	flag.StringVar(&rpkiURL, "rpki-url", "https://rpki-validator.ripe.net/json?exclude=routeOrigins&exclude=routerKeys", "Comma separated Routinator JSON URLs with RPKI data")
	flag.StringVar(&aspaFile, "aspa-file", "", "Path to a local ASPA JSON file (default: empty)")
	flag.StringVar(&rpkiFile, "rpki-file", "", "Path to a local RPKI JSON file (default: empty)")
	flag.BoolVar(&aspaUseURL, "aspa-use-url", true, "Use ASPA URL for fetching ASPA data (default: true), when false the local ASPA file will be used if provided")
	flag.BoolVar(&rpkiUseURL, "rpki-use-url", true, "Use RPKI URL for fetching RPKI data (default: true), when false the local RPKI file will be used if provided")
	flag.StringVar(&statsSrvAddr, "stats", ":8080", "Stats server address (default: :8080)")
	flag.IntVar(&syntheticAS, "synthetic-as", 0, "Synthetic AS number (default: 0)")
	flag.BoolVar(&isSyntheticSrc, "synthetic-src", false, "Enable synthetic source (default: false), when true then bgp updates are received from a non direct bgp source, example from bgpinjector")
	flag.StringVar(&localRouteRole, "local-route-role", "", "Local role (default: empty), used to specify the role of the local BGP router, accepted values are: `customer`, `provider`, `peer`, `routeserver`, `routeserverclient`")
	flag.StringVar(&peerRouteRole, "peer-route-role", "", "Peer role (default: empty), used to specify the role of the BGP peer, accepted values are: `customer`, `provider`, `peer`, `routeserver`, `routeserverclient`")
	flag.StringVar(&peerRoleCfg, "peer-role-cfg", "", "YAML file (default: empty) mapping router IP, peer IP, and peer ASN to a local and peer route-role pair")
	flag.BoolVar(&allowExpiredFileSnapshot, "allow-expired-file-snapshot", false, "Allow expired file snapshot (default: false), use for testing purposes ONLY")
}

func main() {
	logo := `
	+-----------------------------------------------+
	| gobmp-route-validator                  v0.1.0 |
	| Developed and maintained by Serguei Bezverkhi |
	| sbezverk@cisco.com                            |
	+-----------------------------------------------+
	`

	flag.Parse()
	_ = flag.Set("logtostderr", "true")

	glog.Info(logo)

	// Root context: cancelled when a shutdown signal (SIGINT/SIGTERM) is received.
	// This allows retry loops in the Kafka consumer constructor to be interrupted
	// cleanly if the operator wants to stop the application before it connects.
	ctx, cancelCtx := context.WithCancel(context.Background())
	defer cancelCtx()
	stop := tools.SetupSignalHandler()
	go func() {
		<-stop
		cancelCtx()
	}()

	statsSrv, err := statsserver.New(statsSrvAddr, time.Now().UTC())
	if err != nil {
		glog.Errorf("failed to instantiate stats server: %v", err)
		os.Exit(1)
	}
	statsSrvErrCh, err := startStatsServer(ctx, statsSrv)
	if err != nil {
		glog.Errorf("failed to start stats server: %v", err)
		os.Exit(1)
	}
	if isSyntheticSrc && syntheticAS == 0 {
		glog.Errorf("synthetic source is enabled but synthetic AS number is not provided, exiting")
		os.Exit(1)
	}
	if glog.V(5) {
		glog.Infof("stats server started: address=%s", statsSrv.Addr())
	}

	afisafiProcessor := make(afisafiprocessor.AfiSafiProcessorRegistryType)
	afisafiProcessor[gobmptopics.UnicastMessageV4Topic] = &unicastip.UnicastIPProcessor{}
	afisafiProcessor[gobmptopics.UnicastMessageV6Topic] = &unicastip.UnicastIPProcessor{}

	// Check if expired file snapshot is allowed via command-line flag
	expiredFileSnapshotAllowed := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "allow-expired-file-snapshot" {
			expiredFileSnapshotAllowed = true
		}
	})

	var rpkiValidator *rpki.Validator
	var aspaValidator *aspa.Validator
	var rpkiCfg rpki.ValidatorConfig
	var aspaCfg aspa.ValidatorConfig
	validators := []validator.RouteValidator{}

	if rpkiEnabled {
		if !rpkiUseURL && rpkiFile == "" {
			glog.Errorf("either RPKI URL must be used or a local RPKI file must be provided")
			os.Exit(1)
		}
		if rpkiUseURL && rpkiURL == "" {
			glog.Errorf("RPKI URL must be provided when rpki-use-url is true")
			os.Exit(1)
		}
		if rpkiUseURL {
			rpkiFile = "/tmp/vrps.cache.json"
		}
		rpkiCfg = rpki.ValidatorConfig{
			SnapshotConfig: snapshot.SourceConfig{
				Name: "rpki-validator",
				SourceType: func() string {
					if rpkiUseURL {
						return "url"
					}
					return "file"
				}(),
				SourceFormat:             "json",
				SourceFile:               rpkiFile,
				SourceURLs:               splitCSV(rpkiURL),
				LoadRetryInterval:        1 * time.Minute,
				RefreshInterval:          15 * time.Minute,
				FetchTimeout:             120 * time.Second,
				MaxResponseBytes:         256 * 1024 * 1024, // 256 MB
				RequireInitial:           true,
				StaleAfter:               1 * time.Hour,
				ExpireAfter:              24 * time.Hour,
				AllowExpiredFileSnapshot: expiredFileSnapshotAllowed,
			},
			LogInvalid: true,
			LogValid:   true,
		}
		if glog.V(5) {
			glog.Infof("RPKI config: enabled=%t source_type=%s source_format=%s vrp_file=%s vrp_urls=%v load_retry_interval=%s refresh_interval=%s fetch_timeout=%s max_response_bytes=%d require_initial=%t stale_after=%s expire_after=%s",
				rpkiEnabled, rpkiCfg.SnapshotConfig.SourceType, rpkiCfg.SnapshotConfig.SourceFormat, rpkiCfg.SnapshotConfig.SourceFile, rpkiCfg.SnapshotConfig.SourceURLs, rpkiCfg.SnapshotConfig.LoadRetryInterval,
				rpkiCfg.SnapshotConfig.RefreshInterval, rpkiCfg.SnapshotConfig.FetchTimeout, rpkiCfg.SnapshotConfig.MaxResponseBytes, rpkiCfg.SnapshotConfig.RequireInitial, rpkiCfg.SnapshotConfig.StaleAfter, rpkiCfg.SnapshotConfig.ExpireAfter)
		}
		if glog.V(5) {
			glog.Infof("initializing RPKI validator")
		}
		rpkiValidator, err = rpki.NewValidator(ctx, &rpkiCfg, statsSrv)
		if err != nil {
			glog.Errorf("failed to create RPKI validator: %v, rpki check will be disabled", err)
			rpkiEnabled = false
		} else {
			if glog.V(5) {
				glog.Infof("RPKI validator initialized")
			}
			validators = append(validators, &validator.RPKIRouteValidator{Validator: rpkiValidator})
		}
	}
	if aspaEnabled {
		if !aspaUseURL && aspaFile == "" {
			glog.Errorf("either ASPA URL must be used or a local ASPA file must be provided")
			os.Exit(1)
		}
		if aspaUseURL && aspaURL == "" {
			glog.Errorf("ASPA URL must be provided when aspa-use-url is true")
			os.Exit(1)
		}
		if aspaUseURL {
			aspaFile = "/tmp/aspa.cache.json"
		}
		aspaCfg = aspa.ValidatorConfig{
			SnapshotConfig: snapshot.SourceConfig{
				Name: "aspa-validator",
				SourceType: func() string {
					if aspaUseURL {
						return "url"
					}
					return "file"
				}(),
				SourceFormat:             "json",
				SourceFile:               aspaFile,
				SourceURLs:               splitCSV(aspaURL),
				LoadRetryInterval:        1 * time.Minute,
				RefreshInterval:          15 * time.Minute,
				FetchTimeout:             120 * time.Second,
				MaxResponseBytes:         256 * 1024 * 1024,
				StaleAfter:               1 * time.Hour,
				ExpireAfter:              24 * time.Hour,
				RequireInitial:           true,
				AllowExpiredFileSnapshot: expiredFileSnapshotAllowed,
			},
			IsSyntheticSrc: isSyntheticSrc,
			SyntheticAS:    syntheticAS,
			LogInvalid:     true,
			LogValid:       true,
		}
		var rrCfg *aspa.RouteRolesConfig
		if peerRoleCfg != "" {
			rrCfg, err = aspa.LoadRouteRolesConfigFromYaml(peerRoleCfg)
			if err != nil {
				glog.Errorf("failed to load route roles config: %v", err)
				os.Exit(1)
			}
		}
		if err := aspa.CheckRouteRole(peerRouteRole); err != nil {
			glog.Errorf("invalid peer role configuration: %v", err)
			os.Exit(1)
		}
		if err := aspa.CheckRouteRole(localRouteRole); err != nil {
			glog.Errorf("invalid local role configuration: %v", err)
			os.Exit(1)
		}
		if err := aspa.CheckRoleCompatibility(peerRouteRole, localRouteRole); err != nil {
			glog.Errorf("incompatible peer and local roles: %v", err)
			os.Exit(1)
		}
		ref, err := aspa.NewRouteRoleReference(rrCfg, localRouteRole, peerRouteRole)
		if err != nil {
			glog.Errorf("failed to create route role reference: %v", err)
			os.Exit(1)
		}
		aspaCfg.RouteRoleRef = ref
		if glog.V(5) {
			glog.Infof("ASPA config: enabled=%t source_type=%s source_format=%s source_file=%s source_urls=%v load_retry_interval=%s refresh_interval=%s fetch_timeout=%s max_response_bytes=%d require_initial=%t stale_after=%s expire_after=%s synthetic_src=%t synthetic_as=%d",
				aspaEnabled, aspaCfg.SnapshotConfig.SourceType, aspaCfg.SnapshotConfig.SourceFormat, aspaCfg.SnapshotConfig.SourceFile, aspaCfg.SnapshotConfig.SourceURLs, aspaCfg.SnapshotConfig.LoadRetryInterval,
				aspaCfg.SnapshotConfig.RefreshInterval, aspaCfg.SnapshotConfig.FetchTimeout, aspaCfg.SnapshotConfig.MaxResponseBytes, aspaCfg.SnapshotConfig.RequireInitial, aspaCfg.SnapshotConfig.StaleAfter, aspaCfg.SnapshotConfig.ExpireAfter,
				aspaCfg.IsSyntheticSrc, aspaCfg.SyntheticAS)
		}
		if glog.V(5) {
			glog.Infof("initializing ASPA validator")
		}
		aspaValidator, err = aspa.NewValidator(ctx, &aspaCfg, statsSrv)
		if err != nil {
			glog.Errorf("failed to create ASPA validator: %v, ASPA check will be disabled", err)
			aspaEnabled = false
		} else {
			if glog.V(5) {
				glog.Infof("ASPA validator initialized")
			}
			validators = append(validators, &validator.ASPARouteValidator{Validator: aspaValidator})
		}
	}

	topicsMap, err := buildTopicRoutes("", "", []string{
		gobmptopics.UnicastMessageV4Topic,
		gobmptopics.UnicastMessageV6Topic,
		gobmptopics.L3vpnMessageV4Topic,
		gobmptopics.L3vpnMessageV6Topic,
	})
	if err != nil {
		glog.Errorf("failed to build topic routes: %v", err)
		os.Exit(1)
	}
	pub, err := kafka_producer.NewKafkaPublisher(ctx, &kafka_producer.Config{ServerAddress: kafkaAddr}, topicsMap)
	if err != nil {
		glog.Errorf("failed to create Kafka publisher: %v", err)
		os.Exit(1)
	}
	_ = pub.Start()

	var handler validator.Handler
	handler = func(ctx context.Context, env *commontypes.InspectionEnvelope, complete func(error), metadata map[string]any) error {
		event := &commontypes.ValidationEvent{
			Route:    env.Route,
			Raw:      env.Raw,
			Outcome:  []*commontypes.ValidationOutcome{},
			Metadata: metadata,
		}
		for _, v := range validators {
			if v != nil {
				outcome := v.Validate(ctx, env.Route)
				event.Outcome = append(event.Outcome, &outcome)
			}
		}
		if pub == nil {
			complete(nil)
			return nil
		}
		return pub.Enqueue(ctx, event, complete)
	}

	bmpConsumer, err := kafka_consumer.NewKafkaConsumer(
		ctx,
		kafkaAddr,
		afisafiProcessor,
		statsSrv,
		handler,
	)
	if err != nil {
		glog.Errorf("failed to create Kafka consumer: %v", err)
		os.Exit(1)
	}
	bmpConsumer.Start()
	// Wait for shutdown signal
	done := false
	for !done {
		select {
		case err := <-bmpConsumer.GetErrC():
			glog.Errorf("Error from consumer: %v", err)
		case err := <-statsSrvErrCh:
			if err != nil {
				glog.Errorf("stats server stopped with error: %v", err)
			} else {
				glog.Info("stats server stopped")
			}
			cancelCtx()
			done = true
		case <-ctx.Done():
			done = true
		}
	}
	// Graceful shutdown: stop consumer first, then let processors exit through context cancellation.
	glog.Info("Shutdown signal received, stopping Kafka consumer...")
	bmpConsumer.Stop()
	pub.Stop()
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelShutdown()
	if err := statsSrv.Shutdown(shutdownCtx); err != nil {
		glog.Errorf("failed to stop stats server: %v", err)
	}
	glog.Info("Kafka consumer stopped, stopping route validator...")
	glog.Info("Shutting down gobmp_route_validator...")
}

func splitCSV(raw string) []string {
	items := strings.Split(raw, ",")
	out := make([]string, 0, len(items))
	for _, item := range items {
		item = strings.TrimSpace(item)
		if item != "" {
			out = append(out, item)
		}
	}

	return out
}

func startStatsServer(ctx context.Context, statsSrv statsserver.StatsServer) (<-chan error, error) {
	if statsSrv == nil {
		return nil, fmt.Errorf("stats server is nil")
	}
	errCh := make(chan error, 1)
	go func() {
		errCh <- statsSrv.Start()
	}()

	timer := time.NewTimer(statsStartupCheckTimeout)
	defer timer.Stop()

	select {
	case err := <-errCh:
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("stats server stopped during startup")
	case <-timer.C:
		return errCh, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func buildTopicRoutes(inPrefix, outPrefix string, gobmpTopics []string) (map[string]string, error) {
	const parsedNamespace = "gobmp.parsed."

	routes := make(map[string]string, len(gobmpTopics))
	for _, topic := range gobmpTopics {
		suffix, ok := strings.CutPrefix(topic, parsedNamespace)
		if !ok || suffix == "" {
			return nil, fmt.Errorf("invalid GoBMP parsed topic %q", topic)
		}

		input := kafka_producer.WithTopicPrefix(inPrefix, topic)
		output := kafka_producer.WithTopicPrefix(outPrefix, "gobmp.validated."+suffix)
		routes[input] = output
	}

	return routes, nil
}
