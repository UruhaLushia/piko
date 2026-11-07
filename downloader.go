package piko

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/UruhaLushia/piko/internal/dialer"
)

const minBytesPerConnection = 5 * 1024 * 1024

type downloader struct {
	client              *http.Client
	clients             []*http.Client
	selector            *dialer.Selector
	connectionMu        sync.Mutex
	connections         map[net.Conn]*rangeConnectionState
	sourceURL           string
	url                 string
	sources             []Source
	sourceMu            sync.Mutex
	sourceState         []sourceState
	primarySource       int
	exploreAt           time.Time
	sourceLimit         int
	ua                  string
	headers             http.Header
	retries             int
	stallTimeout        time.Duration
	progress            func(Progress)
	resume              bool
	hedgeEnabled        bool
	hedgeMismatch       atomic.Bool
	hedgeNoGain         atomic.Int32
	sourceConcurrency   int
	concurrencyStrategy ConcurrencyStrategy
	resumed             int64
	total               int64
	remoteSize          int64
	rangeOffset         int64
	resumeETag          string
	resumeTime          string

	done atomic.Int64

	speedMu      sync.Mutex
	nextSpeedID  int64
	activeSpeeds map[int64]rangeSpeed
	recentSpeeds map[int]rangeSpeed
}

type rangeSpeed struct {
	source int
	rate   float64
	at     time.Time
}

type rangeConnectionState struct {
	users   int
	retired atomic.Bool
}

type Client struct {
	opts     Options
	client   *http.Client
	clients  []*http.Client
	selector *dialer.Selector
}

func NewClient(opts Options) (*Client, error) {
	opts = opts.normalize()

	clients := compactHTTPClients(opts.HTTPClients)
	client := opts.HTTPClient
	var selector *dialer.Selector
	switch {
	case client != nil:
		if len(clients) == 0 {
			clients = []*http.Client{client}
		}
	case len(clients) > 0:
		client = clients[0]
	default:
		var err error
		clients, selector, err = newHTTPClients(opts.Connections, HTTPOptions{
			Timeout:            opts.Timeout,
			Protocol:           opts.Protocol,
			ConnectionStrategy: opts.ConnectionStrategy,
			AddressFamily:      opts.AddressFamily,
			Insecure:           opts.Insecure,
			Proxy:              opts.Proxy,
			ProxyFunc:          opts.ProxyFunc,
			Resolver:           opts.Resolver,
		})
		if err != nil {
			return nil, err
		}
		client = clients[0]
	}
	if selector == nil {
		selector = newDialSelector(opts.ConnectionStrategy, opts.AddressFamily)
	}

	opts.Headers = opts.Headers.Clone()
	return &Client{opts: opts, client: client, clients: clients, selector: selector}, nil
}

func (c *Client) Download(ctx context.Context, rawURL string) (Result, error) {
	d := newDownloader(rawURL, c.opts, c.client, c.clients, c.selector)
	return d.run(ctx, c.opts)
}

// DownloadBytes downloads rawURL into memory without creating files.
func (c *Client) DownloadBytes(ctx context.Context, rawURL string) ([]byte, Result, error) {
	d := newDownloader(rawURL, c.opts, c.client, c.clients, c.selector)
	return d.runBytes(ctx, c.opts)
}

// DownloadBytesRange downloads exactly length bytes starting at offset without
// probing the remote size first. A zero length returns an empty result.
func (c *Client) DownloadBytesRange(ctx context.Context, rawURL string, offset int64, length int64) ([]byte, Result, error) {
	opts := c.opts
	opts.Offset = offset
	opts.Length = length
	d := newDownloader(rawURL, opts, c.client, c.clients, c.selector)
	return d.runBytesRange(ctx, opts)
}

// Download downloads rawURL using opts and returns the resolved output details.
func Download(ctx context.Context, rawURL string, opts Options) (Result, error) {
	client, err := NewClient(opts)
	if err != nil {
		return Result{}, err
	}
	return client.Download(ctx, rawURL)
}

// DownloadBytes downloads rawURL into memory without creating files.
func DownloadBytes(ctx context.Context, rawURL string, opts Options) ([]byte, Result, error) {
	client, err := NewClient(opts)
	if err != nil {
		return nil, Result{}, err
	}
	return client.DownloadBytes(ctx, rawURL)
}

// DownloadBytesRange downloads a known byte range without probing the remote
// size first. Reuse Client.DownloadBytesRange for repeated range reads.
func DownloadBytesRange(ctx context.Context, rawURL string, offset int64, length int64, opts Options) ([]byte, Result, error) {
	client, err := NewClient(opts)
	if err != nil {
		return nil, Result{}, err
	}
	return client.DownloadBytesRange(ctx, rawURL, offset, length)
}

func newDownloader(rawURL string, opts Options, client *http.Client, clients []*http.Client, selector *dialer.Selector) *downloader {
	sources := normalizedSources(rawURL, opts.Sources)
	sourceLimit := opts.Connections
	if len(sources) > 1 {
		sourceLimit = min(sourceLimit, 6)
	}
	return &downloader{
		client:              client,
		clients:             clients,
		selector:            selector,
		sourceURL:           rawURL,
		ua:                  opts.UserAgent,
		headers:             opts.Headers,
		retries:             opts.Retries,
		stallTimeout:        opts.StallTimeout,
		progress:            opts.Progress,
		resume:              opts.Resume,
		hedgeEnabled:        opts.HedgeEnabled,
		sourceConcurrency:   max(opts.Connections, 1),
		concurrencyStrategy: opts.ConcurrencyStrategy,
		rangeOffset:         opts.Offset,
		sources:             sources,
		url:                 sources[0].URL,
		sourceState:         make([]sourceState, len(sources)),
		sourceLimit:         max(1, sourceLimit),
	}
}

func normalizedSources(rawURL string, configured []Source) []Source {
	if len(configured) == 0 {
		return []Source{{URL: rawURL}}
	}
	out := make([]Source, 0, len(configured)+1)
	seen := make(map[string]struct{}, len(configured)+1)
	for _, source := range configured {
		if source.URL == "" {
			continue
		}
		if _, ok := seen[source.URL]; ok {
			continue
		}
		seen[source.URL] = struct{}{}
		out = append(out, source)
	}
	if len(out) == 0 {
		return []Source{{URL: rawURL}}
	}
	return out
}

func compactHTTPClients(clients []*http.Client) []*http.Client {
	if len(clients) == 0 {
		return nil
	}
	compacted := make([]*http.Client, 0, len(clients))
	for _, client := range clients {
		if client != nil {
			compacted = append(compacted, client)
		}
	}
	return compacted
}

func (d *downloader) run(ctx context.Context, opts Options) (Result, error) {
	result, err := d.plan(ctx, opts, true)
	if err != nil {
		return Result{SourceStats: d.sourceStats()}, err
	}

	if !result.Discarded {
		if err := prepareOutput(result.Output, opts.Force); err != nil {
			return Result{}, err
		}
	}

	if opts.Started != nil {
		opts.Started(result)
	}

	d.total = result.Size
	if result.Segmented {
		err = d.downloadParts(ctx, result.Output, result.Size, result.PartSize, result.Connections, opts.Force)
	} else {
		err = d.downloadSingle(ctx, result.Output, result.Size, opts.Force)
	}
	result.SourceStats = d.sourceStats()
	return result, err
}

func (d *downloader) plan(ctx context.Context, opts Options, allowDiscard bool) (Result, error) {
	parsed, err := url.Parse(d.url)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return Result{}, fmt.Errorf("invalid url: %q", d.url)
	}

	info, err := d.inspectSources(ctx)
	if err != nil {
		return Result{}, err
	}
	d.resumeETag = info.etag
	d.resumeTime = info.lastModified
	d.remoteSize = info.size
	if info.finalURL != "" {
		d.url = info.finalURL
		if finalURL, err := url.Parse(info.finalURL); err == nil && finalURL.Scheme != "" && finalURL.Host != "" {
			parsed = finalURL
		}
	}
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}

	output := resolveOutputPath(opts.Output, parsed, info.suggested)
	discard := allowDiscard && IsNullOutput(output)

	selectionSize, partial, err := selectedRange(info.size, opts.Offset, opts.Length)
	if err != nil {
		return Result{}, err
	}
	if partial && (!info.rangeable || info.size <= 0) {
		return Result{}, fmt.Errorf("byte range requires a rangeable resource with a known size")
	}

	connections := opts.Connections
	if connections > 1 && info.rangeable && selectionSize > 0 {
		bytesPerConnection := max(opts.PartSize, int64(minBytesPerConnection))
		maxUseful := max(int((selectionSize+bytesPerConnection-1)/bytesPerConnection), 1)
		if len(d.sources) > 1 {
			samples := int((selectionSize + minTailPartSize - 1) / minTailPartSize)
			maxUseful = max(maxUseful, min(len(d.sources), samples))
		}
		if connections > maxUseful {
			connections = maxUseful
		}
	}
	parallel := connections > 1 && info.rangeable && selectionSize > 0
	segmented := partial || info.hasSizedRange()
	if !segmented {
		connections = 1
	}

	return Result{
		Output:      output,
		Offset:      opts.Offset,
		Size:        selectionSize,
		TotalSize:   info.size,
		Rangeable:   info.rangeable,
		Discarded:   discard,
		FinalURL:    d.url,
		Connections: connections,
		Parallel:    parallel,
		PartSize:    opts.PartSize,
		Segmented:   segmented,
	}, nil
}

func selectedRange(total int64, offset int64, length int64) (int64, bool, error) {
	if offset < 0 {
		return 0, false, fmt.Errorf("negative offset %d", offset)
	}
	if length < 0 {
		return 0, false, fmt.Errorf("negative length %d", length)
	}
	partial := offset > 0 || length > 0
	if !partial || total <= 0 {
		return total, partial, nil
	}
	if offset >= total {
		return 0, true, fmt.Errorf("offset %d outside resource size %d", offset, total)
	}

	size := total - offset
	if length > 0 {
		size = min(size, length)
	}
	return size, true, nil
}

func (d *downloader) setCommonHeaders(req *http.Request) {
	req.Header.Set("User-Agent", d.ua)
	req.Header.Set("Accept-Encoding", "identity")
	applyHeaders(req, d.headers)
}

func applyHeaders(req *http.Request, headers http.Header) {
	for name, values := range headers {
		if strings.EqualFold(name, "Host") {
			if len(values) > 0 {
				req.Host = values[len(values)-1]
			}
			continue
		}
		req.Header.Del(name)
		for _, value := range values {
			req.Header.Add(name, value)
		}
	}
}

func (d *downloader) setSourceHeaders(req *http.Request, source int) {
	if source < 0 || source >= len(d.sources) {
		return
	}
	applyHeaders(req, d.sources[source].Headers)
}
