package telemetry

import "energy-optimiser/config"

func FromConfig(cfg config.DeviceMonitor) (*Client, error) {
	if err := cfg.ValidateNative(); err != nil {
		return nil, err
	}
	return New(Config{URL: cfg.URL, Token: cfg.Token, SourceID: cfg.HistorySourceID, WriterSourceID: cfg.SourceID, AllowPlainHTTP: cfg.AllowPlainHTTP})
}
