package lib

import (
	"io/ioutil"
	"net/http"
	"strings"
	"testing"
)

func resp404(body string) *http.Response {
	return &http.Response{StatusCode: 404, Body: ioutil.NopCloser(strings.NewReader(body))}
}

// Only a real 10015 may switch a webhook bucket to fail-fast 404s; a deleted
// thread (10003) or message (10008) must not poison a shared webhook.
func TestIsUnknownWebhookBody(t *testing.T) {
	cases := map[string]bool{
		`{"message": "Unknown Webhook", "code": 10015}`: true,
		`{"message": "Unknown Channel", "code": 10003}`: false,
		`{"message": "Unknown Message", "code": 10008}`: false,
		`404 page not found`:                            false,
		``:                                              false,
	}
	for body, want := range cases {
		if got := isUnknownWebhookBody(resp404(body)); got != want {
			t.Errorf("%q: got %v, want %v", body, got, want)
		}
	}
	if isUnknownWebhookBody(nil) {
		t.Error("nil response must not fail fast")
	}
}
