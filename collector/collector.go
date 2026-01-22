// Copyright 2017-2018 The NATS Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package collector

import (
	"encoding/json"
	"fmt"
	"io/ioutil"
	"net/http"
	"strings"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	namespace = "gnatsd"
)

// CollectedServer is a NATS server polled by this collector
type CollectedServer struct {
	URL string
	ID  string
}

// NATSCollector collects NATS metrics
type NATSCollector struct {
	sync.Mutex
	Stats      map[string]interface{}
	httpClient *http.Client
	endpoint   string
	servers    []*CollectedServer

	// Route metrics for routez endpoint (keyed by metric name like "in_msgs")
	RouteStats map[string]*prometheus.GaugeVec
}

// newPrometheusGaugeVec creates a custom GaugeVec
// Based on our current integration, we're going to treat all metrics as gauges.
// We are going to call the set message on the gauge when we receive an updated
// metrics pull.
func newPrometheusGaugeVec(subsystem string, name string, help string) (metric *prometheus.GaugeVec) {
	if help == "" {
		help = name
	}
	opts := prometheus.GaugeOpts{
		Namespace: namespace,
		Subsystem: subsystem,
		Name:      name,
		Help:      help,
	}
	metric = prometheus.NewGaugeVec(opts, []string{"server_id"})

	Tracef("Created metric: %s, %s, %s, %s", namespace, subsystem, name, help)
	return metric
}

// newPrometheusRouteGaugeVec creates a GaugeVec for per-route metrics
// with additional labels for route identification
func newPrometheusRouteGaugeVec(name string, help string) *prometheus.GaugeVec {
	if help == "" {
		help = name
	}
	opts := prometheus.GaugeOpts{
		Namespace: namespace,
		Subsystem: "routez",
		Name:      "route_" + name,
		Help:      help,
	}
	metric := prometheus.NewGaugeVec(opts, []string{"server_id", "route_id", "remote_id"})

	Tracef("Created route metric: %s, routez, route_%s, %s", namespace, name, help)
	return metric
}

// GetMetricURL retrieves a NATS Metrics JSON.
// This can be called against any monitoring URL for NATS.
// On any this function will error, warn and return nil.
func getMetricURL(httpClient *http.Client, URL string) (response map[string]interface{}, err error) {
	resp, err := httpClient.Get(URL)
	if err != nil {
		return nil, err
	}

	defer func() {
		_ = resp.Body.Close()
	}()

	body, err := ioutil.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	err = json.Unmarshal(body, &response)
	if err != nil {
		return nil, err
	}

	return response, err
}

// Describe the metric to the Prometheus server.
func (nc *NATSCollector) Describe(ch chan<- *prometheus.Desc) {
	nc.Lock()
	defer nc.Unlock()

	// for each stat in nc.Stats
	for _, k := range nc.Stats {
		switch m := k.(type) {

		// Describe the stat to the channel
		case *prometheus.GaugeVec:
			m.Describe(ch)
		case *prometheus.CounterVec:
			m.Describe(ch)
		default:
			Tracef("Describe: Unknown metric type: %v", k)
		}
	}

	// Describe route metrics for routez endpoint
	for _, m := range nc.RouteStats {
		m.Describe(ch)
	}
}

// makeRequests makes HTTP request to the NATS server(s) monitor URLs and returns
// a map of responses.
func (nc *NATSCollector) makeRequests() map[string]map[string]interface{} {
	// query the URL for the most recent stats.
	// get all the Metrics at once, then set the stats and collect them together.
	resps := make(map[string]map[string]interface{})
	for _, u := range nc.servers {
		var err error
		resps[u.ID], err = getMetricURL(nc.httpClient, u.URL)
		if err != nil {
			Debugf("ignoring server %s: %v", u.ID, err)
			delete(resps, u.ID)
		}
	}
	return resps
}

// collectStatsFromRequests collects the statistics from a set of responses
// returned by a NATS server.
func (nc *NATSCollector) collectStatsFromRequests(key string, stat interface{}, resps map[string]map[string]interface{}, ch chan<- prometheus.Metric) {
	switch m := stat.(type) {
	case *prometheus.GaugeVec:
		for id, response := range resps {
			switch v := response[key].(type) {
			case float64: // not sure why, but all my json numbers are coming here.
				m.WithLabelValues(id).Set(v)
			default:
				Debugf("value no longer a float", id, v)
			}
		}
		m.Collect(ch) // update the stat.
	case *prometheus.CounterVec:
		for id, response := range resps {
			switch v := response[key].(type) {
			case float64: // not sure why, but all my json numbers are coming here.
				m.WithLabelValues(id).Add(v)
			default:
				Debugf("value no longer a float", id, v)
			}
		}
		m.Collect(ch) // update the stat.
	default:
		Tracef("Unknown Metric Type %s", key)
	}
}

// Collect all metrics for all URLs to send to Prometheus.
func (nc *NATSCollector) Collect(ch chan<- prometheus.Metric) {
	nc.Lock()
	defer nc.Unlock()

	resps := nc.makeRequests()
	if len(resps) > 0 {
		for key, stat := range nc.Stats {
			nc.collectStatsFromRequests(key, stat, resps, ch)
		}

		// Collect per-route metrics for routez endpoint
		if nc.endpoint == "routez" {
			nc.collectRouteStats(resps, ch)
		}
	}
}

// collectRouteStats collects per-route metrics from routez responses
func (nc *NATSCollector) collectRouteStats(resps map[string]map[string]interface{}, ch chan<- prometheus.Metric) {
	// Reset all route metrics to handle routes that have been removed
	for _, m := range nc.RouteStats {
		m.Reset()
	}

	for serverID, response := range resps {
		routes, ok := response["routes"].([]interface{})
		if !ok {
			continue
		}

		for _, r := range routes {
			route, ok := r.(map[string]interface{})
			if !ok {
				continue
			}

			// Extract route identification
			rid := ""
			if v, ok := route["rid"].(float64); ok {
				rid = fmt.Sprintf("%.0f", v)
			}

			remoteID := ""
			if v, ok := route["remote_id"].(string); ok {
				remoteID = v
			}

			// Collect each metric for this route
			for _, metricName := range routeMetricNames {
				if gauge, ok := nc.RouteStats[metricName]; ok {
					if v, ok := route[metricName].(float64); ok {
						gauge.WithLabelValues(serverID, rid, remoteID).Set(v)
					}
				}
			}
		}
	}

	// Collect all route metrics
	for _, m := range nc.RouteStats {
		m.Collect(ch)
	}
}

// routeMetricNames defines the metrics to extract from each route in routez
var routeMetricNames = []string{"in_msgs", "out_msgs", "in_bytes", "out_bytes", "pending_size", "subscriptions"}

// loadMetricConfigFromResponse builds the configuration
// For each NATS Metrics endpoint (/*z) get the first URL
// to determine the list of possible metrics.
func (nc *NATSCollector) initMetricsFromServers() {
	var response map[string]interface{}
	var err error

	nc.Stats = make(map[string]interface{})

	// gets URLs until one responds.
	for _, v := range nc.servers {
		Tracef("Initializing metrics collection from: %s", v.URL)
		response, err = getMetricURL(nc.httpClient, v.URL)
		if err != nil {
			// if a server is not running, silently ignore it.
			if strings.Contains(err.Error(), "connection refused") {
				Debugf("Unable to connect to the NATS server: %v", err)
			} else {
				// TODO:  Do not retry for other errors?
				Errorf("Error loading metric config from response: %s", err)
			}
		} else {
			break
		}
	}

	// for each metric
	for k := range response {
		//  if it's not already defined in metricDefinitions
		_, ok := nc.Stats[k]
		if !ok {
			i := response[k]
			switch v := i.(type) {
			case float64: // all json numbers are handled here.
				nc.Stats[k] = newPrometheusGaugeVec(nc.endpoint, k, "")
			case string:
				// do nothing
			default:
				// not one of the types currently handled
				Tracef("Unknown type:  %v, %v", k, v)
			}
		}
	}

	// Initialize per-route metrics for routez endpoint
	if nc.endpoint == "routez" {
		nc.RouteStats = make(map[string]*prometheus.GaugeVec)
		for _, metricName := range routeMetricNames {
			nc.RouteStats[metricName] = newPrometheusRouteGaugeVec(metricName, "")
		}
	}
}

// NewCollector creates a new NATS Collector from a list of monitoring URLs.
// Each URL should be to a specific endpoint (e.g. varz, connz, subsz, or routez)
func NewCollector(endpoint string, servers []*CollectedServer) *NATSCollector {
	// TODO:  Potentially add TLS config in the transport.
	tr := &http.Transport{}
	hc := &http.Client{Transport: tr}
	nc := &NATSCollector{
		httpClient: hc,
		endpoint:   endpoint,
	}

	// create our own deep copy, and tweak the urls to be polled
	// for this type of endpoint
	nc.servers = make([]*CollectedServer, len(servers))
	for i, s := range servers {
		nc.servers[i] = &CollectedServer{
			ID:  s.ID,
			URL: s.URL + "/" + endpoint,
		}
	}

	nc.initMetricsFromServers()

	return nc
}
