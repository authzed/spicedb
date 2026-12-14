package releases

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	githubNamespace  = "authzed"
	githubRepository = "spicedb"
)

// GetSourceRepository returns the source repository path for SpiceDB.
func GetSourceRepository() string {
	return fmt.Sprintf("github.com/%s/%s", githubNamespace, githubRepository)
}

// Release represents a release of SpiceDB.
type Release struct {
	// Version is the version of the release.
	Version string

	// PublishedAt is when the release was published, in UTC.
	PublishedAt time.Time

	// ViewURL is the URL at which the release can be viewed.
	ViewURL string
}

// GetLatestRelease returns the latest release of SpiceDB, as reported by the GitHub API.
func GetLatestRelease(ctx context.Context) (*Release, error) {
	return getLatestReleaseWithClient(ctx, http.DefaultClient)
}

func getLatestReleaseWithClient(ctx context.Context, httpClient *http.Client) (*Release, error) {
	url := fmt.Sprintf("https://api.github.com/repos/%s/%s/releases/latest", githubNamespace, githubRepository)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}

	req.Header.Set("Accept", "application/vnd.github+json")

	resp, err := httpClient.Do(req) //nolint:gosec  // re: SSRF: nothing is actually user-controllable that i can see.
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, unexpectedStatusError(resp)
	}

	var ghResp struct {
		Name        string    `json:"name"`
		PublishedAt time.Time `json:"published_at"`
		HTMLURL     string    `json:"html_url"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&ghResp); err != nil {
		return nil, fmt.Errorf("decoding GitHub release response: %w", err)
	}

	return &Release{
		Version:     ghResp.Name,
		PublishedAt: ghResp.PublishedAt.UTC(),
		ViewURL:     ghResp.HTMLURL,
	}, nil
}

// maxErrorBodyBytes bounds how much of an error response is read into the error message.
const maxErrorBodyBytes = 512

// unexpectedStatusError describes a non-200 response from the GitHub API. It includes GitHub's
// own explanation and the remaining rate limit, so that a report from a user tells a transient
// rate limit apart from a change to the API.
func unexpectedStatusError(resp *http.Response) error {
	msg := "unexpected status from GitHub releases API: " + resp.Status
	if remaining := resp.Header.Get("X-RateLimit-Remaining"); remaining != "" {
		msg += fmt.Sprintf(" (rate limit remaining: %s)", remaining)
	}

	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))

	// GitHub's error bodies are JSON with a "message" field; fall back to the raw body.
	var ghErr struct {
		Message string `json:"message"`
	}
	if err := json.Unmarshal(body, &ghErr); err == nil && ghErr.Message != "" {
		return fmt.Errorf("%s: %s", msg, ghErr.Message)
	}
	if trimmed := strings.TrimSpace(string(body)); trimmed != "" {
		return fmt.Errorf("%s: %s", msg, trimmed)
	}
	return errors.New(msg)
}
