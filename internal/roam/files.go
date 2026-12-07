package roam

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// Roam's own hosts for files.
const (
	DefaultUploadURL = "https://uploads.ro.am"
	DefaultWebURL    = "https://ro.am"
)

// Upload sends a file to Roam's tus 1.0 server, as Roam's app does with
// tus-js-client: one creation request with the asset's upload token, then
// one PATCH with the whole body. Neither follows a redirect to another
// host, where Go would replay the file.
func Upload(ctx context.Context, hc *http.Client, endpoint, uploadToken string, body io.Reader, size int64) error {
	hc = sameOrigin(hc)
	if endpoint == "" {
		endpoint = DefaultUploadURL
	}
	create, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
	if err != nil {
		return err
	}
	create.Header.Set("Tus-Resumable", "1.0.0")
	create.Header.Set("Upload-Length", strconv.FormatInt(size, 10))
	create.Header.Set("Authorization", "Bearer "+uploadToken)
	resp, err := hc.Do(create)
	if err != nil {
		return fmt.Errorf("roam: the upload did not start: %w", stripURL(err))
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		return fmt.Errorf("roam: the upload was refused with status %d", resp.StatusCode)
	}
	loc, err := url.Parse(resp.Header.Get("Location"))
	if err != nil || resp.Header.Get("Location") == "" {
		return fmt.Errorf("roam: the upload server gave no location")
	}
	base, _ := url.Parse(endpoint)
	target := base.ResolveReference(loc)
	// The bytes and the upload token go only where the creation went: a
	// Location on another host, or one that drops https, is refused.
	if origin(target) != origin(base) {
		return fmt.Errorf("roam: the upload server named another host")
	}
	patch, err := http.NewRequestWithContext(ctx, http.MethodPatch, target.String(), body)
	if err != nil {
		return err
	}
	patch.ContentLength = size
	patch.Header.Set("Tus-Resumable", "1.0.0")
	patch.Header.Set("Upload-Offset", "0")
	patch.Header.Set("Content-Type", "application/offset+octet-stream")
	patch.Header.Set("Authorization", "Bearer "+uploadToken)
	resp, err = hc.Do(patch)
	if err != nil {
		return fmt.Errorf("roam: the upload did not finish: %w", stripURL(err))
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		return fmt.Errorf("roam: the upload was refused with status %d", resp.StatusCode)
	}
	return nil
}

// AssetURL is where Roam's app downloads an asset's file.
func AssetURL(web, assetID, name string) string {
	if web == "" {
		web = DefaultWebURL
	}
	if name == "" {
		name = "file"
	}
	return web + "/assets/" + url.PathEscape(assetID) + "/content/" + url.PathEscape(name)
}

// Download fetches an asset's file with the account's token. The caller
// closes the body.
func Download(ctx context.Context, hc *http.Client, rawURL, token string) (*http.Response, error) {
	hc = keepToken(hc)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	if token != "" {
		req.Header.Set(TokenHeader, token)
	}
	resp, err := hc.Do(req)
	if err != nil {
		return nil, fmt.Errorf("roam: the file did not download: %w", stripURL(err))
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, fmt.Errorf("roam: the file was refused with status %d", resp.StatusCode)
	}
	return resp, nil
}

// keepToken is hc with a redirect rule that keeps the account's token on
// the host it was meant for. Go's client carries a header it does not know
// to every host a redirect names, so a redirect to another origin, such as
// a CDN, goes without the token.
func keepToken(hc *http.Client) *http.Client {
	if hc == nil {
		hc = http.DefaultClient
	}
	out := *hc
	prev := hc.CheckRedirect
	out.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) > 0 && origin(req.URL) != origin(via[0].URL) {
			req.Header.Del(TokenHeader)
		}
		if prev != nil {
			return prev(req, via)
		}
		if len(via) >= 10 {
			return errors.New("roam: stopped after 10 redirects")
		}
		return nil
	}
	return &out
}

// sameOrigin is hc with a redirect rule that refuses any redirect to
// another origin: for a request whose address or body must not leave the
// host it was meant for, such as the socket's upgrade, whose query holds
// the client's JWTs, or a tus upload.
func sameOrigin(hc *http.Client) *http.Client {
	if hc == nil {
		hc = http.DefaultClient
	}
	out := *hc
	prev := hc.CheckRedirect
	out.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) > 0 && origin(req.URL) != origin(via[0].URL) {
			return errors.New("roam: a redirect to another host")
		}
		if prev != nil {
			return prev(req, via)
		}
		if len(via) >= 10 {
			return errors.New("roam: stopped after 10 redirects")
		}
		return nil
	}
	return &out
}

func origin(u *url.URL) string {
	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case "ws":
		scheme = "http"
	case "wss":
		scheme = "https"
	}
	return scheme + "://" + strings.ToLower(u.Host)
}
