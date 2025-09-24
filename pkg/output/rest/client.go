package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	BodyTypeJSON = "json"
	BodyTypeForm = "form"
	BodyTypeXML  = "xml"
)

const (
	headerContentType   = "Content-Type"
	jsonContentType     = "application/json"
	xmlContentType      = "text/xml;charset=UTF-8"
	formDataContentType = "application/x-www-form-urlencoded"
)

var (
	BadRequestErr      = errors.New("bad request")
	NotFoundErr        = errors.New("not found")
	InternalServerErr  = errors.New("internal server error")
	UnauthorizedErr    = errors.New("unauthorized")
	ForbiddenErr       = errors.New("forbidden")
	ConflictErr        = errors.New("conflict")
	UnknownBodyTypeErr = errors.New("unknown body type")
	TimeoutErr         = errors.New("request timeout")
	CanceledErr        = errors.New("request canceled")
)

// RequestOption is a function that configures Options
type RequestOption func(*Options)

// Options struct holds configuration for HTTP requests
type Options struct {
	BasicAuth       BasicAuth
	Headers, Params map[string]string
	Body, Response  interface{}
	BodyType        string
	Timeout         int64
	RetryTimeout    int64
	MaxRetries      int
	RetryDelay      time.Duration
}

// BasicAuth holds credentials for basic authentication
type BasicAuth struct {
	Username string
	Password string
}

// WithBasicAuth sets the basic authentication credentials for the request
func WithBasicAuth(username, password string) RequestOption {
	return func(opts *Options) {
		opts.BasicAuth = BasicAuth{
			Username: username,
			Password: password,
		}
	}
}

// WithHeaders sets the headers for the request
func WithHeaders(headers map[string]string) RequestOption {
	return func(opts *Options) {
		opts.Headers = headers
	}
}

// WithParams sets the query parameters for the request
func WithParams(params map[string]string) RequestOption {
	return func(opts *Options) {
		opts.Params = params
	}
}

// WithBody sets the body for the request
func WithBody(body interface{}) RequestOption {
	return func(opts *Options) {
		opts.Body = body
	}
}

// WithResponse sets the expected response type for the request
func WithResponse(response interface{}) RequestOption {
	return func(opts *Options) {
		opts.Response = response
	}
}

// WithBodyType sets the content type of the request body (e.g., "application/json")
func WithBodyType(bodyType string) RequestOption {
	return func(opts *Options) {
		opts.BodyType = bodyType
	}
}

// WithTimeout sets the overall timeout for the request in milliseconds
func WithTimeout(timeout int64) RequestOption {
	return func(opts *Options) {
		opts.Timeout = timeout
	}
}

// WithRetryTimeout sets the timeout for each retry attempt in milliseconds
func WithRetryTimeout(timeout int64) RequestOption {
	return func(opts *Options) {
		opts.RetryTimeout = timeout
	}
}

// WithRetries sets the maximum number of retries for the request
func WithRetries(maxRetries int) RequestOption {
	return func(opts *Options) {
		opts.MaxRetries = maxRetries
	}
}

// WithRetryDelay sets the base delay between retries
func WithRetryDelay(delay time.Duration) RequestOption {
	return func(opts *Options) {
		opts.RetryDelay = delay
	}
}

type HttpClient interface {
	Request(ctx context.Context, url, method string, opts ...RequestOption) error
}

// Client represents an HTTP client
type Client struct {
	httpClient *http.Client
}

// NewClient creates a new HTTP client
func NewClient() HttpClient {
	return &Client{
		httpClient: &http.Client{},
	}
}

// prepareBody encodes the request body based on the specified body type
func (c Client) prepareBody(opts Options) (bytes.Buffer, error) {
	var bodyBuffer bytes.Buffer

	if opts.Body == nil {
		return bodyBuffer, nil
	}

	var err error
	switch opts.BodyType {
	case BodyTypeXML:
		err = xml.NewEncoder(&bodyBuffer).Encode(opts.Body)
	case BodyTypeJSON:
		err = json.NewEncoder(&bodyBuffer).Encode(opts.Body)
	case BodyTypeForm:
		formData, ok := opts.Body.(map[string]string)
		if !ok {
			return bodyBuffer, errors.New("body is not a map[string]string")
		}

		values := url.Values{}
		for key, value := range formData {
			values.Add(key, value)
		}

		_, err = bodyBuffer.WriteString(values.Encode())
	default:
		return bodyBuffer, fmt.Errorf("%w: %s", UnknownBodyTypeErr, opts.BodyType)
	}

	if err != nil {
		return bodyBuffer, fmt.Errorf("failed to encode body: %w", err)
	}

	return bodyBuffer, nil
}

// prepareRequest constructs an HTTP request with the provided URL, method, body, and options
func (c Client) prepareRequest(
	ctx context.Context,
	requestURL, method string,
	body *bytes.Buffer,
	opts Options,
) (*http.Request, error) {
	request, err := http.NewRequestWithContext(ctx, method, requestURL, body)
	if err != nil {
		return nil, fmt.Errorf("failed to prepare request: %w", err)
	}

	if opts.BasicAuth.Username != "" && opts.BasicAuth.Password != "" {
		request.SetBasicAuth(opts.BasicAuth.Username, opts.BasicAuth.Password)
	}

	for key, value := range opts.Headers {
		request.Header.Set(key, value)
	}

	if len(opts.Params) > 0 {
		q := request.URL.Query()
		for key, value := range opts.Params {
			q.Add(key, value)
		}
		request.URL.RawQuery = q.Encode()
	}

	switch opts.BodyType {
	case BodyTypeXML:
		request.Header.Set(headerContentType, xmlContentType)
	case BodyTypeJSON:
		request.Header.Set(headerContentType, jsonContentType)
	case BodyTypeForm:
		request.Header.Set(headerContentType, formDataContentType)
	}

	return request, nil
}

// handleContextError converts context errors to appropriate client errors
func (c Client) handleContextError(err error) (*http.Response, error) {
	if err == context.DeadlineExceeded {
		return nil, TimeoutErr
	}
	return nil, CanceledErr
}

// prepareRetryRequest prepares a request for retry with the given context
func (c Client) prepareRetryRequest(request *http.Request, ctx context.Context) (*http.Request, error) {
	var reqClone *http.Request

	// Create a new request with the retry context
	if request.GetBody != nil {
		bodyReadCloser, err := request.GetBody()
		if err != nil {
			return nil, fmt.Errorf("failed to get request body for retry: %w", err)
		}
		reqClone = request.WithContext(ctx)
		reqClone.Body = bodyReadCloser
	} else {
		reqClone = request.WithContext(ctx)
	}

	// Copy headers for all attempts
	reqClone.Header = request.Header.Clone()

	return reqClone, nil
}

func (c Client) executeRequest(
	ctx context.Context,
	request *http.Request,
	retryTimeout time.Duration,
	maxRetries int,
	retryDelay time.Duration,
) (*http.Response, error) {
	var response *http.Response
	var lastErr error

	// Calculate maximum delay (2 seconds is a reasonable upper limit)
	maxDelay := 2 * time.Second

	// Execute the request with retries
	for attempt := 0; attempt <= maxRetries; attempt++ {
		// Check if the parent context is already cancelled
		if ctx.Err() != nil {
			return c.handleContextError(ctx.Err())
		}

		// Create a context with timeout for this retry attempt
		retryCtx, cancelRetry := context.WithTimeout(ctx, retryTimeout)

		// Ensure cancelRetry is called in all exit paths from this iteration
		reqClone, err := c.prepareRetryRequest(request, retryCtx)
		if err != nil {
			cancelRetry()
			return nil, err
		}

		// Execute the request
		response, err = c.httpClient.Do(reqClone)

		if err == nil {
			// Success! Cancel the retry context and return the response
			cancelRetry()
			return response, nil
		}

		// Store the error for potential later use
		lastErr = err

		// Check if the error is retryable
		isRetryable := isRetryableError(err)

		// If not retryable or we've reached max retries, cancel and return
		if !isRetryable || attempt >= maxRetries {
			cancelRetry()
			break
		}

		log.Printf("attempt: %d, retryable error: %v, retrying in %v", attempt, err, retryDelay)

		// Calculate backoff duration
		backoffDuration := calculateBackoff(attempt, retryDelay, maxDelay)

		// Cancel the retry context since we're done with this attempt
		cancelRetry()

		// Wait before retrying, but respect the parent context
		select {
		case <-ctx.Done():
			// Parent context was canceled while waiting to retry
			return c.handleContextError(ctx.Err())
		case <-time.After(backoffDuration):
			// Continue with retry
		}
	}

	// If we've exhausted all retries, return the last error
	return nil, lastErr
}

func isRetryableError(err error) bool {
	if err == nil {
		return false
	}

	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}

	errStr := err.Error()
	return strings.Contains(errStr, "dial") ||
		strings.Contains(errStr, "connection") ||
		strings.Contains(errStr, "network") ||
		strings.Contains(errStr, "timeout") ||
		strings.Contains(errStr, "refused") ||
		strings.Contains(errStr, "canceled") ||
		strings.Contains(errStr, "cancelled")
}

func calculateBackoff(attempt int, retryDelay time.Duration, maxDelay time.Duration) time.Duration {
	// Calculate backoff duration with exponential backoff and jitter
	multiplier := 1 << uint(attempt)
	backoff := float64(retryDelay) * float64(multiplier)

	// Add jitter (up to 20% randomness)
	backoff = backoff * (0.8 + 0.2*rand.Float64())

	// Ensure we don't exceed max delay
	if backoff > float64(maxDelay) {
		backoff = float64(maxDelay)
	}

	return time.Duration(backoff)
}

// Response processes the HTTP response, decoding it into the provided response object
func (c Client) Response(response *http.Response, opts Options) error {
	defer response.Body.Close()

	// Map of HTTP status codes to corresponding errors
	statusCodeErrors := map[int]error{
		http.StatusBadRequest:          BadRequestErr,
		http.StatusUnauthorized:        UnauthorizedErr,
		http.StatusForbidden:           ForbiddenErr,
		http.StatusNotFound:            NotFoundErr,
		http.StatusConflict:            ConflictErr,
		http.StatusInternalServerError: InternalServerErr,
	}

	// Check if we have a predefined error for this status code
	if err, exists := statusCodeErrors[response.StatusCode]; exists {
		return err
	}

	// If we have a successful response and a response object to decode into
	if response.StatusCode >= 200 && response.StatusCode < 300 && opts.Response != nil {
		switch opts.BodyType {
		case BodyTypeJSON:
			return json.NewDecoder(response.Body).Decode(opts.Response)
		case BodyTypeXML:
			return xml.NewDecoder(response.Body).Decode(opts.Response)
		}
	}

	return nil
}

// Request sends an HTTP request with the specified URL, method, and options
func (c Client) Request(ctx context.Context, url, method string, opts ...RequestOption) error {
	options := &Options{}
	for _, opt := range opts {
		opt(options)
	}

	// Set default values if not provided
	timeout := time.Duration(options.Timeout) * time.Millisecond
	retryTimeout := time.Duration(options.RetryTimeout) * time.Millisecond
	maxRetries := options.MaxRetries
	retryDelay := options.RetryDelay

	if timeout <= 0 {
		timeout = 8000 * time.Millisecond // Default to 5000 milliseconds (8 seconds)
	}
	if retryTimeout <= 0 {
		retryTimeout = 2000 * time.Millisecond // Default to 2000 milliseconds (2 seconds)
	}
	if maxRetries <= 0 {
		maxRetries = 3 // Default to 5 retries
	}
	if retryDelay <= 0 {
		retryDelay = 500 * time.Millisecond // Default to 500 milliseconds
	}

	// Create a context with the overall timeout
	// This ensures that all parts of the request process use the same timeout constraints
	timeoutCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	body, err := c.prepareBody(*options)
	if err != nil {
		return err
	}

	request, err := c.prepareRequest(timeoutCtx, url, method, &body, *options)
	if err != nil {
		return err
	}

	response, err := c.executeRequest(timeoutCtx, request, retryTimeout, maxRetries, retryDelay)
	if err != nil {
		return err
	}

	return c.Response(response, *options)
}
