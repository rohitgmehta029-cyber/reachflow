package channel

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"time"
)

// defaultClient is shared by the provider adapters.
var defaultClient = &http.Client{Timeout: 15 * time.Second}

// do sends req and maps the response to nil, ErrTransient or ErrPermanent.
// 429 and 5xx are worth retrying; other 4xx mean the request itself is wrong.
func do(ctx context.Context, c *http.Client, req *http.Request, provider string) error {
	if c == nil {
		c = defaultClient
	}
	resp, err := c.Do(req.WithContext(ctx))
	if err != nil {
		return fmt.Errorf("%s: %v: %w", provider, err, ErrTransient)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 2<<10))
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return nil
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
		return fmt.Errorf("%s: HTTP %d: %s: %w", provider, resp.StatusCode, body, ErrTransient)
	default:
		return fmt.Errorf("%s: HTTP %d: %s: %w", provider, resp.StatusCode, body, ErrPermanent)
	}
}
