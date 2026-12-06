package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"sort"
	"strconv"
)

const defaultSubscriber = "default"

type subscriber struct {
	URL    string `json:"url"`
	Secret string `json:"secret"`
}

func readSubscribers(config, legacyURL, legacySecret string) (map[string]subscriber, error) {
	subscribers := map[string]subscriber{defaultSubscriber: {URL: legacyURL, Secret: legacySecret}}
	if config != "" {
		subscribers = nil
		if err := json.Unmarshal([]byte(config), &subscribers); err != nil {
			return nil, errors.New("WEBHOOK_SUBSCRIBERS must be a JSON object")
		}
	}
	if len(subscribers) == 0 {
		return nil, errors.New("at least one subscriber is required")
	}
	for id, sub := range subscribers {
		target, err := url.Parse(sub.URL)
		if !eventID.MatchString(id) || err != nil || target.Hostname() == "" || target.User != nil ||
			(target.Scheme != "http" && target.Scheme != "https") || sub.Secret == "" {
			return nil, fmt.Errorf("invalid subscriber %q: provide a valid ID, HTTP(S) URL without credentials, and secret", id)
		}
	}
	return subscribers, nil
}

func subscriberIDs(subscribers map[string]subscriber) []string {
	ids := make([]string, 0, len(subscribers))
	for id := range subscribers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func workerCount() (int, error) {
	value := os.Getenv("WORKER_COUNT")
	if value == "" {
		return 4, nil
	}
	count, err := strconv.Atoi(value)
	if err != nil || count < 1 || count > 64 {
		return 0, errors.New("WORKER_COUNT must be between 1 and 64")
	}
	return count, nil
}
