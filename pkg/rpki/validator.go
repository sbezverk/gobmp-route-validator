package rpki

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/gaissmai/bart"
	"github.com/golang/glog"
	statsserver "github.com/sbezverk/tools/stats_server"
)

type vrpBucket struct {
	byASN map[uint32]int // origin ASN -> maxLength
}

var newVRPHTTPClient = func(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			Proxy: http.ProxyFromEnvironment,
		},
	}
}

func NewValidator(cfg *ValidatorConfig, statsSrv statsserver.StatsServer) (*Validator, error) {
	if cfg == nil {
		return nil, fmt.Errorf("validator config is nil")
	}
	cfg.SourceType = strings.ToLower(strings.TrimSpace(cfg.SourceType))
	cfg.SourceFormat = strings.ToLower(strings.TrimSpace(cfg.SourceFormat))

	validator := &Validator{
		cfg:      cfg,
		statsSrv: statsSrv,
	}
	if statsSrv != nil {
		if err := statsSrv.RegisterStatsProvider("rpki-validator", validator); err != nil {
			glog.Errorf("failed to register RPKI stats provider: %v", err)
		}
	}
	state := SnapshotUnavailable
	validator.SnapshotStatus.Store(&state)
	switch cfg.SourceType {
	case "file":
		glog.Warningf("RPKI source type \"file\" should be used only for testing/demo, please use \"url\" instead for production environment")
	case "url":
	default:
		return nil, fmt.Errorf("%w: %s", RPKIErrInvalidSourceType, cfg.SourceType)
	}

	switch cfg.SourceFormat {
	case "json":
	default:
		return nil, fmt.Errorf("%w: %s", RPKIErrInvalidSourceFormat, cfg.SourceFormat)
	}
	if cfg.VRPFile == "" {
		cfg.VRPFile = "vrps.json"
	}
	if glog.V(5) {
		glog.Infof("creating RPKI validator: source_type=%s source_format=%s vrp_file=%s vrp_urls=%v require_initial=%t load_retry_interval=%s refresh_interval=%s fetch_timeout=%s max_response_bytes=%d stale_after=%s expire_after=%s",
			cfg.SourceType, cfg.SourceFormat, cfg.VRPFile, cfg.VRPURL, cfg.RequireInitial, cfg.LoadRetryInterval, cfg.RefreshInterval,
			cfg.FetchTimeout, cfg.MaxResponseBytes, cfg.StaleAfter, cfg.ExpireAfter)
	}
	var tbl *VRPTable
	var err error
	var indx int
	oldSnapshot := false
	switch cfg.SourceType {
	case "file":
		if glog.V(5) {
			glog.Infof("loading RPKI VRP table from file: file=%s", cfg.VRPFile)
		}
		tbl, err = loadVRPTableFromFile(cfg.VRPFile)
		if err != nil {
			glog.Errorf("failed to load vrp table from file %s: %v", cfg.VRPFile, err)
			if !cfg.RequireInitial {
				return validator, nil
			}
			return nil, fmt.Errorf("failed to load vrp table from file %s: %v", cfg.VRPFile, err)
		}
		if glog.V(5) {
			glog.Infof("loaded RPKI VRP table from file: file=%s roas=%d", cfg.VRPFile, len(tbl.ROAs))
		}
	case "url":
		if len(cfg.VRPURL) == 0 {
			return nil, fmt.Errorf("%w: no VRP URLs provided for source type \"url\"", RPKIErrInvalidSourceType)
		}
		parsedURLs := make([]*url.URL, 0, len(cfg.VRPURL))
		for _, item := range cfg.VRPURL {
			purl, err := url.Parse(item)
			if err != nil {
				return nil, fmt.Errorf("%w: invalid VRP URL %s", RPKIErrInvalidSourceURL, item)
			}
			if purl.Scheme != "https" || purl.Host == "" {
				return nil, fmt.Errorf("%w: invalid VRP URL %s, must be https with a valid host", RPKIErrInvalidSourceURL, item)
			}
			parsedURLs = append(parsedURLs, purl)
		}
		cfg.parsedURLs = parsedURLs
		cfg.cacheFile = filepath.Join(filepath.Dir(cfg.VRPFile), "vrps."+strconv.FormatInt(time.Now().Unix(), 10)+".json")
		if glog.V(5) {
			glog.Infof("loading RPKI VRP table from URL source: urls=%v cache_file=%s fallback_file=%s", cfg.VRPURL, cfg.cacheFile, cfg.VRPFile)
		}
		tbl, indx, err = loadVRPTableFromURL(cfg)
		if err != nil {
			glog.Errorf("failed to load vrp table from URL: %v", err)
			// URL source failed, attempt to load from file but marked as stale
			// Checking if the file exists and not older than ExpiredAfter duration
			fs, err := os.Stat(cfg.VRPFile)
			if err != nil {
				glog.Errorf("VRP file %s access error: %v, cannot load stale snapshot", cfg.VRPFile, err)
				if !cfg.RequireInitial {
					return validator, nil
				}
				return nil, fmt.Errorf("failed to load vrp table from URL: %v", err)
			}
			if glog.V(5) {
				glog.Infof("falling back to stale RPKI VRP file: file=%s mod_time=%s age=%s", cfg.VRPFile, fs.ModTime().UTC().Format(time.RFC3339), time.Since(fs.ModTime()))
			}
			tbl, err = loadVRPTableFromFile(cfg.VRPFile)
			if err != nil {
				glog.Errorf("failed to load vrp table from file %s: %v", cfg.VRPFile, err)
				if !cfg.RequireInitial {
					return validator, nil
				}
				return nil, fmt.Errorf("failed to load vrp table from file %s: %v", cfg.VRPFile, err)
			}
			staleSnapshotTime := fs.ModTime()
			if generatedAt := vrpTableGeneratedAt(tbl); !generatedAt.IsZero() {
				staleSnapshotTime = generatedAt
			}
			if time.Since(staleSnapshotTime) > cfg.ExpireAfter {
				glog.Errorf("VRP file %s generated at %s is older than ExpireAfter duration, cannot load stale snapshot", cfg.VRPFile, staleSnapshotTime.UTC().Format(time.RFC3339))
				if !cfg.RequireInitial {
					return validator, nil
				}
				return nil, fmt.Errorf("failed to load vrp table from URL: %v", err)
			}
			oldSnapshot = true
			if glog.V(5) {
				glog.Infof("loaded stale RPKI VRP table from file: file=%s roas=%d freshness_time=%s", cfg.VRPFile, len(tbl.ROAs), staleSnapshotTime.UTC().Format(time.RFC3339))
			}
		}
	}
	if tbl == nil {
		if !cfg.RequireInitial {
			return validator, nil
		}
		return nil, fmt.Errorf("vrp table is nil")
	}
	switch cfg.SourceType {
	case "file":
		validator.snapshotSrc = cfg.VRPFile
	case "url":
		validator.snapshotSrc = cfg.VRPURL[indx]
		if cfg.VRPFile != "" && !oldSnapshot {
			// All check of the downloaded VRP table is done, now we can rename the cache file to the final VRP file name
			if glog.V(5) {
				glog.Infof("promoting downloaded RPKI VRP cache: cache_file=%s final_file=%s", cfg.cacheFile, cfg.VRPFile)
			}
			tf, err := os.CreateTemp(filepath.Dir(cfg.VRPFile), ".vrps-*.json")
			if err != nil {
				glog.Errorf("failed to create temp cache file: %v", err)
				if !cfg.RequireInitial {
					return validator, nil
				}
				return nil, fmt.Errorf("failed to create temp cache file: %v", err)
			}
			cf, err := os.Open(cfg.cacheFile)
			if err != nil {
				glog.Errorf("failed to open cache file %s: %v", cfg.cacheFile, err)
				if !cfg.RequireInitial {
					return validator, nil
				}
				return nil, fmt.Errorf("failed to open cache file %s: %v", cfg.cacheFile, err)
			}
			_, err = io.Copy(tf, cf)
			if err != nil {
				glog.Errorf("failed to copy cache file to temp cache file: %v", err)
				if !cfg.RequireInitial {
					return validator, nil
				}
				return nil, fmt.Errorf("failed to copy cache file to temp cache file: %v", err)
			}
			if err := cf.Close(); err != nil {
				glog.Errorf("failed to close cache file %s: %v", cfg.cacheFile, err)
				if !cfg.RequireInitial {
					return validator, nil
				}
				return nil, fmt.Errorf("failed to close cache file %s: %v", cfg.cacheFile, err)
			}
			if err := tf.Close(); err != nil {
				glog.Errorf("failed to close temp cache file %s: %v", tf.Name(), err)
				if !cfg.RequireInitial {
					return validator, nil
				}
				return nil, fmt.Errorf("failed to close temp cache file %s: %v", tf.Name(), err)
			}
			if err := os.Rename(tf.Name(), cfg.VRPFile); err != nil {
				glog.Errorf("failed to rename temp cache file to VRP file: %v", err)
				if !cfg.RequireInitial {
					return validator, nil
				}
				return nil, fmt.Errorf("failed to rename temp cache file to VRP file: %v", err)
			}
			if glog.V(5) {
				glog.Infof("promoted downloaded RPKI VRP cache: temp_file=%s final_file=%s", tf.Name(), cfg.VRPFile)
			}
			// Safe to revmove the cache file now
			if err := os.Remove(cfg.cacheFile); err != nil {
				glog.Errorf("failed to remove cache file %s: %v", cfg.cacheFile, err)
				if !cfg.RequireInitial {
					return validator, nil
				}
				return nil, fmt.Errorf("failed to remove cache file %s: %v", cfg.cacheFile, err)
			}
			if glog.V(5) {
				glog.Infof("removed downloaded RPKI VRP cache file: cache_file=%s", cfg.cacheFile)
			}
		}
	}
	if err := validator.installVRPTable(tbl); err != nil {
		glog.Errorf("failed to install vrp table: %v", err)
		if !cfg.RequireInitial {
			return validator, nil
		}
		return nil, fmt.Errorf("failed to install vrp table")
	}
	if oldSnapshot {
		validator.snapshotSrc = cfg.VRPFile
		state := SnapshotStale
		validator.SnapshotStatus.Store(&state)
		if glog.V(5) {
			glog.Infof("RPKI validator using stale snapshot: source_file=%s status=%s", cfg.VRPFile, state.String())
		}
	}
	if glog.V(5) {
		snapshot := validator.snapshot.Load()
		if snapshot != nil {
			glog.Infof("RPKI validator snapshot ready: status=%s source=%s vrps=%d ipv4=%d ipv6=%d loaded_at=%s build_duration=%s",
				validator.getSnapshotStatus().String(), validator.snapshotSrc, snapshot.VRPCount, snapshot.IPV4Count, snapshot.IPV6Count,
				snapshot.LoadedAt.Format(time.RFC3339), snapshot.BuildDuration)
		}
	}

	validator.rpkiSourceBytesTotal.Add(tbl.FileSize)

	return validator, nil
}

func (v *Validator) installVRPTable(tbl *VRPTable) error {
	buildStarted := time.Now()
	if err := validateVRPTable(tbl); err != nil {
		return err
	}
	if glog.V(5) {
		glog.Infof("building RPKI VRP snapshot: vrps=%d", len(tbl.ROAs))
		logRPKIMemory("before_build_snapshot")
	}

	snapshot := &Snapshot{
		LoadedAt: time.Now().UTC(),
		Source:   v.cfg.SourceType,
		VRPCount: len(tbl.ROAs),
	}
	if generatedAt := vrpTableGeneratedAt(tbl); !generatedAt.IsZero() {
		snapshot.GeneratedAt = generatedAt
	}
	var bartTable bart.Table[vrpBucket]
	for _, roa := range tbl.ROAs {
		prefix, err := netip.ParsePrefix(roa.Prefix)
		if err != nil {
			return fmt.Errorf("failed to parse prefix %s: %v", roa.Prefix, err)
		}
		prefix = prefix.Masked()
		if prefix.Addr().Is4() {
			snapshot.IPV4Count++
		} else {
			snapshot.IPV6Count++
		}
		asnStr := strings.TrimPrefix(roa.ASN, "AS")
		asn, err := strconv.ParseUint(asnStr, 10, 32)
		if err != nil {
			return fmt.Errorf("failed to parse ASN %s: %v", roa.ASN, err)
		}
		bucket, ok := bartTable.Get(prefix)
		if !ok {
			bucket = vrpBucket{
				byASN: make(map[uint32]int),
			}
		}
		if maxLength, ok := bucket.byASN[uint32(asn)]; !ok || roa.MaxLength > maxLength {
			bucket.byASN[uint32(asn)] = roa.MaxLength
		}
		bartTable.Insert(prefix, bucket)
	}

	snapshot.table = &bartTable
	snapshot.BuildDuration = time.Since(buildStarted)
	v.snapshot.Store(snapshot)
	state := SnapshotFresh
	v.SnapshotStatus.Store(&state)
	v.recordSnapshotLoadSuccess(buildStarted)
	if glog.V(5) {
		logRPKIMemory("after_build_snapshot")
		glog.Infof("installed RPKI VRP snapshot: source_type=%s vrps=%d ipv4=%d ipv6=%d build_duration=%s",
			snapshot.Source, snapshot.VRPCount, snapshot.IPV4Count, snapshot.IPV6Count, snapshot.BuildDuration)
	}

	return nil
}

func vrpTableGeneratedAt(tbl *VRPTable) time.Time {
	if tbl == nil || tbl.Metadata.GeneratedTime == "" {
		return time.Time{}
	}
	generatedAt, err := time.Parse(time.RFC3339, tbl.Metadata.GeneratedTime)
	if err != nil {
		return time.Time{}
	}
	return generatedAt
}

func validateVRPTable(tbl *VRPTable) error {
	if tbl == nil {
		return fmt.Errorf("vrp table is nil")
	}
	if tbl.Metadata.Generated == 0 {
		return fmt.Errorf("vrp table metadata is missing generated timestamp")
	}
	if tbl.Metadata.GeneratedTime == "" {
		return fmt.Errorf("vrp table metadata is missing generated time")
	}
	if len(tbl.ROAs) == 0 {
		return fmt.Errorf("vrp table has no ROAs")
	}
	for _, roa := range tbl.ROAs {
		if roa.ASN == "" {
			return fmt.Errorf("roa is missing ASN")
		}
		if !strings.HasPrefix(roa.ASN, "AS") {
			return fmt.Errorf("roa ASN is not in the correct format: %s", roa.ASN)
		}
		asnStr := strings.TrimPrefix(roa.ASN, "AS")
		_, err := strconv.ParseUint(asnStr, 10, 32)
		if err != nil {
			return fmt.Errorf("roa ASN is not a valid number: %s", roa.ASN)
		}
		prefix := strings.TrimSpace(roa.Prefix)
		if prefix == "" {
			return fmt.Errorf("roa is missing prefix")
		}
		route, err := netip.ParsePrefix(prefix)
		if err != nil {
			return fmt.Errorf("roa prefix is not valid: %s", prefix)
		}
		if !route.IsValid() {
			return fmt.Errorf("roa prefix is not valid: %s", prefix)
		}
		if roa.MaxLength <= 0 {
			return fmt.Errorf("roa is missing max length")
		}
		if route.Addr().Is4() && roa.MaxLength > 32 {
			return fmt.Errorf("roa max length is invalid for IPv4 prefix: %d", roa.MaxLength)
		}
		if route.Addr().Is6() && roa.MaxLength > 128 {
			return fmt.Errorf("roa max length is invalid for IPv6 prefix: %d", roa.MaxLength)
		}
		if roa.MaxLength < route.Bits() {
			return fmt.Errorf("roa max length is less than the prefix length: %d", roa.MaxLength)
		}
		if roa.TA == "" {
			return fmt.Errorf("roa is missing trust anchor")
		}
	}

	return nil
}

func loadVRPTableFromFile(fn string) (*VRPTable, error) {
	var tbl *VRPTable
	if fn == "" {
		return nil, fmt.Errorf("vrp file is not specified")
	}

	f, err := os.Open(fn)
	if err != nil {
		return nil, fmt.Errorf("failed to open vrp file %s: %v", fn, err)
	}
	defer f.Close()
	if glog.V(5) {
		if fs, err := f.Stat(); err == nil {
			glog.Infof("loading RPKI VRP file: file=%s size=%d format=%s", fn, fs.Size(), filepath.Ext(fn))
		} else {
			glog.Infof("loading RPKI VRP file: file=%s format=%s stat_error=%v", fn, filepath.Ext(fn), err)
		}
		logRPKIMemory("before_load_vrp_file")
	}
	switch filepath.Ext(fn) {
	case ".json":
		tbl, err = loadVRPTableFromJsonFile(f)
		if err != nil {
			return nil, fmt.Errorf("failed to load vrp table from file %s: %v", fn, err)
		}
	// TODO Add csv support

	default:
		return nil, fmt.Errorf("%w: %s", RPKIErrInvalidSourceFormat, filepath.Ext(fn))
	}
	tbl.FileSize = 0
	if fs, err := f.Stat(); err == nil {
		tbl.FileSize = fs.Size()
	}

	return tbl, nil
}

func loadVRPTableFromJsonFile(f *os.File) (*VRPTable, error) {
	var tbl VRPTable
	if glog.V(5) {
		glog.Infof("decoding RPKI VRP JSON file: file=%s", f.Name())
	}
	// TODO: Stream ROAs directly into the BART table to reduce refresh peak memory.
	decoder := json.NewDecoder(f)
	if err := decoder.Decode(&tbl); err != nil {
		return nil, fmt.Errorf("failed to unmarshal vrp table from json: %v", err)
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf("failed to unmarshal vrp table from json: unexpected trailing json")
		}
		return nil, fmt.Errorf("failed to unmarshal vrp table from json: %v", err)
	}
	if glog.V(5) {
		glog.Infof("decoded RPKI VRP JSON file: file=%s roas=%d generated_time=%s", f.Name(), len(tbl.ROAs), tbl.Metadata.GeneratedTime)
		logRPKIMemory("after_decode_vrp_json")
	}
	return &tbl, nil
}

func loadVRPTableFromURL(cfg *ValidatorConfig) (*VRPTable, int, error) {
	var tbl *VRPTable
	var err error
	if cfg == nil {
		return nil, 0, fmt.Errorf("validator config is nil")
	}
	if len(cfg.parsedURLs) == 0 {
		return nil, 0, fmt.Errorf("no VRP URLs provided for source type \"url\"")
	}
	// Download VRP table from one of the provided URLs. Store it in the local cache file, then continue as
	// the VRP table is stored in the file.
	indx, err := downloadAndStoreVRPFromURL(cfg)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to download VRP table from URL: %v", err)
	}
	switch cfg.SourceFormat {
	case "json":
		if glog.V(5) {
			glog.Infof("parsing downloaded RPKI VRP cache: cache_file=%s", cfg.cacheFile)
			logRPKIMemory("before_parse_downloaded_cache")
		}
		tbl, err = loadVRPTableFromFile(cfg.cacheFile)
		if err != nil {
			return nil, 0, fmt.Errorf("failed to load vrp table from file %s: %v", cfg.cacheFile, err)
		}
		if glog.V(5) {
			glog.Infof("parsed downloaded RPKI VRP cache: cache_file=%s roas=%d", cfg.cacheFile, len(tbl.ROAs))
		}
		return tbl, indx, nil
	default:
		return nil, 0, fmt.Errorf("%w: %s", RPKIErrInvalidSourceFormat, cfg.SourceFormat)
	}
}

func downloadAndStoreVRPFromURL(cfg *ValidatorConfig) (int, error) {
	if cfg == nil {
		return 0, fmt.Errorf("validator config is nil")
	}
	if len(cfg.VRPURL) == 0 {
		return 0, fmt.Errorf("no VRP URLs provided for source type \"url\"")
	}
	if cfg.MaxResponseBytes <= 0 {
		return 0, fmt.Errorf("invalid max response bytes: %d", cfg.MaxResponseBytes)
	}
	for _, item := range cfg.parsedURLs {
		if item.Scheme != "https" {
			return 0, fmt.Errorf("%w: invalid VRP URL scheme %s, must be https", RPKIErrInvalidSourceURL, item.Scheme)
		}
	}
	var indx int

	for indx = 0; indx < len(cfg.parsedURLs); indx++ {
		if glog.V(5) {
			glog.Infof("downloading RPKI VRP file: url=%s cache_file=%s timeout=%s max_response_bytes=%d",
				cfg.parsedURLs[indx].String(), cfg.cacheFile, cfg.FetchTimeout, cfg.MaxResponseBytes)
		}
		err := downloadVRPFile(cfg.parsedURLs[indx], cfg.FetchTimeout, cfg.MaxResponseBytes, cfg.cacheFile)
		if err != nil {
			glog.Errorf("failed to download VRP file from URL %s: %v", cfg.parsedURLs[indx].String(), err)
			continue
		}
		if glog.V(5) {
			glog.Infof("downloaded RPKI VRP file: url=%s cache_file=%s url_index=%d", cfg.parsedURLs[indx].String(), cfg.cacheFile, indx)
		}
		return indx, nil
	}

	return 0, fmt.Errorf("failed to download VRP file from all URLs")
}

func logRPKIMemory(stage string) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	glog.Infof("RPKI memory: stage=%s alloc_mib=%d total_alloc_mib=%d sys_mib=%d heap_alloc_mib=%d heap_sys_mib=%d heap_inuse_mib=%d num_gc=%d",
		stage, bytesToMiB(m.Alloc), bytesToMiB(m.TotalAlloc), bytesToMiB(m.Sys),
		bytesToMiB(m.HeapAlloc), bytesToMiB(m.HeapSys), bytesToMiB(m.HeapInuse), m.NumGC)
}

func bytesToMiB(n uint64) uint64 {
	return n / 1024 / 1024
}

func downloadVRPFile(purl *url.URL, timeout time.Duration, maxBytes int64, fn string) error {
	client := newVRPHTTPClient(timeout)
	resp, err := client.Get(purl.String())
	if err != nil {
		return fmt.Errorf("failed to download VRP file from URL %s: %v", purl.String(), err)
	}
	defer resp.Body.Close()
	if glog.V(5) {
		glog.Infof("RPKI VRP HTTP response: url=%s status_code=%d content_length=%d", purl.String(), resp.StatusCode, resp.ContentLength)
	}
	if resp.StatusCode != 200 {
		return fmt.Errorf("failed to download VRP file from URL %s: status code %d", purl.String(), resp.StatusCode)
	}
	if resp.ContentLength > maxBytes {
		return fmt.Errorf("VRP file from URL %s is too large: %d bytes, max allowed is %d bytes", purl.String(), resp.ContentLength, maxBytes)
	}
	f, err := os.Create(fn)
	if err != nil {
		return fmt.Errorf("failed to create local VRP file %s: %v", fn, err)
	}
	defer f.Close()
	limited := io.LimitReader(resp.Body, maxBytes+1)

	n, err := io.Copy(f, limited)
	if err != nil {
		return fmt.Errorf("failed to write VRP file to local file %s: %v", fn, err)
	}

	if n > maxBytes {
		return fmt.Errorf("response exceeded max size")
	}
	if glog.V(5) {
		glog.Infof("wrote RPKI VRP response to file: url=%s file=%s bytes=%d", purl.String(), fn, n)
	}

	return nil
}
