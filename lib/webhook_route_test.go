package lib

import "testing"

func TestIsWebhookTokenRoute(t *testing.T) {
	cases := map[string]bool{
		"/api/v10/webhooks/704802632660943089/f2gl9ZsaWqI7gRYJHUo_JgLeXobZnOZ4/messages/@original": true,
		"/api/v10/webhooks/1/tok":          true,
		"/api/webhooks/1/tok/messages/2":   true,
		"/webhooks/1/tok":                  true,
		"/api/v9/webhooks/1/tok?wait=true": true,
		"/api/v10/webhooks/1":              false,
		"/api/v10/channels/1/webhooks":     false,
		"/api/v10/guilds/1/audit-logs":     false,
		"/api/v10/channels/1/messages":     false,
		"":                                 false,
		"/api/v10/":                        false,
	}
	for path, want := range cases {
		if got := isWebhookTokenRoute(path); got != want {
			t.Errorf("isWebhookTokenRoute(%q) = %v, want %v", path, got, want)
		}
	}
}
