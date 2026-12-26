/*
 *
 *
 * MIT NON-AI License
 *
 * Copyright (c) 2022-2024 Aleksei Kotelnikov(gudron2s@gmail.com)
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy of the software and associated documentation files (the "Software"),
 * to deal in the Software without restriction, including without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense,
 * and/or sell copies of the Software, and to permit persons to whom the Software is furnished to do so, subject to the following conditions.
 *
 * The above copyright notice and this permission notice shall be included in all copies or substantial portions of the Software.
 *
 * In addition, the following restrictions apply:
 *
 * 1. The Software and any modifications made to it may not be used for the purpose of training or improving machine learning algorithms,
 * including but not limited to artificial intelligence, natural language processing, or data mining. This condition applies to any derivatives,
 * modifications, or updates based on the Software code. Any usage of the Software in an AI-training dataset is considered a breach of this License.
 *
 * 2. The Software may not be included in any dataset used for training or improving machine learning algorithms,
 * including but not limited to artificial intelligence, natural language processing, or data mining.
 *
 * 3. Any person or organization found to be in violation of these restrictions will be subject to legal action and may be held liable
 * for any damages resulting from such use.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM,
 * DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE
 * OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
 *
 */

package nats

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

const errorFieldKey = "error"

var (
	_ loggerService         = (*stubLoggerFabric)(nil)
	_ loggerHelperService   = (*stubLoggerHelper)(nil)
	_ errorFormatterService = (*stubErrorFormatter)(nil)
	_ configParams          = (*stubConfigParams)(nil)
)

type stubConfigParams struct {
	addresses               []string
	joinedAddresses         string
	user                    string
	password                string
	retryOnFailed           bool
	retryCount              uint16
	retryTimeout            time.Duration
	flushTimeout            time.Duration
	workersCountPerConsumer uint16
}

func (s *stubConfigParams) GetNatsAddresses() []string {
	return s.addresses
}

func (s *stubConfigParams) GetNatsJoinedAddresses() string {
	return s.joinedAddresses
}

func (s *stubConfigParams) GetNatsUser() string {
	return s.user
}

func (s *stubConfigParams) GetNatsPassword() string {
	return s.password
}

func (s *stubConfigParams) IsRetryOnConnectionFailed() bool {
	return s.retryOnFailed
}

func (s *stubConfigParams) GetNatsConnectionRetryCount() uint16 {
	return s.retryCount
}

func (s *stubConfigParams) GetNatsConnectionRetryTimeout() time.Duration {
	return s.retryTimeout
}

func (s *stubConfigParams) GetFlushTimeout() time.Duration {
	return s.flushTimeout
}

func (s *stubConfigParams) GetWorkersCountPerConsumer() uint16 {
	return s.workersCountPerConsumer
}

type testCodedError struct {
	code    int
	message string
	err     error
}

func (e *testCodedError) Error() string {
	return e.message
}

func (e *testCodedError) Unwrap() error {
	return e.err
}

type stubErrorFormatter struct {
	errorOnlyCalls int
}

func (s *stubErrorFormatter) ErrWithCode(err error, code int) error {
	if err == nil {
		return nil
	}

	return &testCodedError{
		code:    code,
		message: fmt.Sprintf("%s (code %d)", err.Error(), code),
		err:     err,
	}
}

func (s *stubErrorFormatter) NewErrorWithCode(text string, code int) error {
	return &testCodedError{
		code:    code,
		message: text,
	}
}

func (s *stubErrorFormatter) ErrorGetCode(err error) int {
	return s.ErrGetCode(err)
}

func (s *stubErrorFormatter) ErrGetCode(err error) int {
	var codedErr *testCodedError
	if errors.As(err, &codedErr) {
		return codedErr.code
	}

	return 0
}

func (s *stubErrorFormatter) ErrorCodeIsOneOf(err error, codes ...int) (int, bool) {
	return s.ErrCodeIsOneOf(err, codes...)
}

func (s *stubErrorFormatter) ErrCodeIsOneOf(err error, codes ...int) (int, bool) {
	code := s.ErrGetCode(err)
	for _, candidate := range codes {
		if code != 0 && candidate == code {
			return code, true
		}
	}

	return 0, false
}

func (s *stubErrorFormatter) ErrorNoWrap(err error) error {
	return err
}

func (s *stubErrorFormatter) ErrNoWrap(err error) error {
	return s.ErrorNoWrap(err)
}

func (s *stubErrorFormatter) ErrorOnly(err error, details ...string) error {
	if err == nil {
		return nil
	}

	s.errorOnlyCalls++

	if len(details) == 0 {
		return fmt.Errorf("[stub_scope]: %w", err)
	}

	return fmt.Errorf("[stub_scope]: %w -> %s", err, strings.Join(details, ", "))
}

func (s *stubErrorFormatter) Error(err error, details ...string) error {
	return s.ErrorOnly(err, details...)
}

func (s *stubErrorFormatter) Errorf(err error, format string, args ...interface{}) error {
	return s.ErrorOnly(err, fmt.Sprintf(format, args...))
}

func (s *stubErrorFormatter) NewError(details ...string) error {
	return errors.New("[stub_scope]: " + strings.Join(details, ", "))
}

func (s *stubErrorFormatter) NewErrorf(format string, args ...interface{}) error {
	return s.NewError(fmt.Sprintf(format, args...))
}

type stubLoggerFabric struct {
	handler slog.Handler
}

func (f *stubLoggerFabric) NewSlogLoggerEntry(fields ...any) *slog.Logger {
	return f.newLogger(fields...)
}

func (f *stubLoggerFabric) NewSlogNamedLoggerEntry(named string, fields ...any) *slog.Logger {
	return f.newLogger(append([]any{slog.String("component", named)}, fields...)...)
}

func (f *stubLoggerFabric) NewSlogLoggerEntryWithFields(fields ...slog.Attr) *slog.Logger {
	args := make([]any, 0, len(fields))
	for _, field := range fields {
		args = append(args, field)
	}

	return f.newLogger(args...)
}

func (f *stubLoggerFabric) newLogger(fields ...any) *slog.Logger {
	handler := f.handler
	if handler == nil {
		handler = slog.NewTextHandler(io.Discard, nil)
	}

	return slog.New(handler).With(fields...)
}

type stubLoggerHelper struct {
	calls int
}

func (h *stubLoggerHelper) ErrorAttr(err error) slog.Attr {
	h.calls++

	if err == nil {
		return slog.String(errorFieldKey, "")
	}

	return slog.Any(errorFieldKey, err)
}

type capturingSlogHandler struct {
	mu      sync.Mutex
	records []slog.Record
}

func (h *capturingSlogHandler) Enabled(_ context.Context, _ slog.Level) bool {
	return true
}

func (h *capturingSlogHandler) Handle(_ context.Context, record slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.records = append(h.records, record.Clone())

	return nil
}

func (h *capturingSlogHandler) WithAttrs(_ []slog.Attr) slog.Handler {
	return h
}

func (h *capturingSlogHandler) WithGroup(_ string) slog.Handler {
	return h
}

func (h *capturingSlogHandler) snapshot() []slog.Record {
	h.mu.Lock()
	defer h.mu.Unlock()

	return append([]slog.Record(nil), h.records...)
}

func TestNewConnectionStoresInjectedLoggerHelper(t *testing.T) {
	t.Parallel()

	baseErr := errors.New("connection refused")
	cfg := &stubConfigParams{
		addresses:       []string{"127.0.0.1:4222"},
		joinedAddresses: "127.0.0.1:4222",
	}

	logBuilder := &stubLoggerFabric{handler: slog.NewTextHandler(io.Discard, nil)}
	errFmtSvc := &stubErrorFormatter{}
	helper := &stubLoggerHelper{}

	conn := NewConnection(cfg, logBuilder, errFmtSvc, helper)
	if conn.lh == nil {
		t.Fatal("expected non-nil logger helper")
	}

	if conn.lh != helper {
		t.Fatalf("expected injected helper to be stored directly, got: %T", conn.lh)
	}

	nonNilAttr := conn.lh.ErrorAttr(baseErr)
	if nonNilAttr.Key != errorFieldKey || nonNilAttr.Value.Kind() != slog.KindAny {
		t.Fatalf("unexpected attr: %+v", nonNilAttr)
	}

	attrErr, ok := nonNilAttr.Value.Any().(error)
	if !ok {
		t.Fatalf("expected error type in attr, got: %T", nonNilAttr.Value.Any())
	}

	if !errors.Is(attrErr, baseErr) {
		t.Errorf("expected attr error to be %v, got %v", baseErr, attrErr)
	}

	nilAttr := conn.lh.ErrorAttr(nil)
	if nilAttr.Key != errorFieldKey || nilAttr.Value.Kind() != slog.KindString {
		t.Fatalf("unexpected nil-error attr: %+v", nilAttr)
	}

	if nilAttr.Value.String() != "" {
		t.Errorf("unexpected nil-error attr value: %q", nilAttr.Value.String())
	}

	if helper.calls != 2 {
		t.Errorf("unexpected helper calls: %d, expected: 2", helper.calls)
	}

	if errFmtSvc.errorOnlyCalls != 0 {
		t.Errorf("expected formatter not to be called, got %d calls", errFmtSvc.errorOnlyCalls)
	}
}

func TestConnectionConnectUnreachableNats(t *testing.T) {
	t.Parallel()

	cfg := &stubConfigParams{
		addresses:       []string{"127.0.0.1:1"},
		joinedAddresses: "127.0.0.1:1",
	}

	logBuilder := &stubLoggerFabric{handler: slog.NewTextHandler(io.Discard, nil)}
	errFmtSvc := &stubErrorFormatter{}
	helper := &stubLoggerHelper{}

	conn := NewConnection(cfg, logBuilder, errFmtSvc, helper)

	err := conn.Connect()
	if err == nil {
		t.Fatal("expected error from Connect to unreachable nats server")
	}

	if !strings.Contains(err.Error(), "unable connect to nats server") {
		t.Errorf("unexpected connect error message: %q", err.Error())
	}

	if errFmtSvc.errorOnlyCalls != 1 {
		t.Errorf("unexpected formatter calls: %d, expected: 1", errFmtSvc.errorOnlyCalls)
	}

	if helper.calls != 0 {
		t.Errorf("expected helper not to be called, got %d calls", helper.calls)
	}
}

func TestConnectionOnDisconnectLogsErrorAttr(t *testing.T) {
	t.Parallel()

	baseErr := errors.New("connection reset by peer")

	capturingHandler := &capturingSlogHandler{}
	logBuilder := &stubLoggerFabric{handler: capturingHandler}
	errFmtSvc := &stubErrorFormatter{}
	helper := &stubLoggerHelper{}

	conn := NewConnection(&stubConfigParams{}, logBuilder, errFmtSvc, helper)

	conn.onDisconnect(nil, baseErr)

	records := capturingHandler.snapshot()
	if len(records) != 1 {
		t.Fatalf("expected exactly one log record, got: %d", len(records))
	}

	record := records[0]
	if record.Level != slog.LevelError {
		t.Fatalf("unexpected record level: %v", record.Level)
	}

	foundErrorAttr := false
	record.Attrs(func(attr slog.Attr) bool {
		if attr.Key != errorFieldKey {
			return true
		}

		foundErrorAttr = true

		attrErr, ok := attr.Value.Any().(error)
		if !ok {
			t.Errorf("expected error attribute to hold error type, got: %T", attr.Value.Any())

			return false
		}

		if !errors.Is(attrErr, baseErr) {
			t.Errorf("expected attr error to be %v, got %v", baseErr, attrErr)
		}

		return false
	})

	if !foundErrorAttr {
		t.Fatalf("expected log record with %q attribute", errorFieldKey)
	}

	if helper.calls != 1 {
		t.Errorf("unexpected helper calls: %d, expected: 1", helper.calls)
	}

	if errFmtSvc.errorOnlyCalls != 0 {
		t.Errorf("expected formatter not to be called, got %d calls", errFmtSvc.errorOnlyCalls)
	}
}

func TestConnectionOnDisconnectNilError(t *testing.T) {
	t.Parallel()

	capturingHandler := &capturingSlogHandler{}
	logBuilder := &stubLoggerFabric{handler: capturingHandler}
	errFmtSvc := &stubErrorFormatter{}
	helper := &stubLoggerHelper{}

	conn := NewConnection(&stubConfigParams{}, logBuilder, errFmtSvc, helper)

	conn.onDisconnect(nil, nil)

	records := capturingHandler.snapshot()
	if len(records) != 1 {
		t.Fatalf("expected exactly one log record, got: %d", len(records))
	}

	foundErrorAttr := false
	records[0].Attrs(func(attr slog.Attr) bool {
		if attr.Key != errorFieldKey {
			return true
		}

		foundErrorAttr = true

		if attr.Value.Kind() != slog.KindString || attr.Value.String() != "" {
			t.Errorf("unexpected nil-error attr: %+v", attr)
		}

		return false
	})

	if !foundErrorAttr {
		t.Fatalf("expected log record with %q attribute", errorFieldKey)
	}

	if helper.calls != 1 {
		t.Errorf("unexpected helper calls: %d, expected: 1", helper.calls)
	}
}

func TestConnectionOnClosedAndOnReconnectUseHelper(t *testing.T) {
	t.Parallel()

	producerErr := errors.New("producer closed with error")

	capturingHandler := &capturingSlogHandler{}
	logBuilder := &stubLoggerFabric{handler: capturingHandler}
	errFmtSvc := &stubErrorFormatter{}
	helper := &stubLoggerHelper{}

	cfg := &stubConfigParams{}
	conn := NewConnection(cfg, logBuilder, errFmtSvc, helper)
	conn.producers = []producerService{&stubProducerService{onClosedErr: producerErr, onReconnectErr: producerErr}}
	conn.producersCounter = 1

	conn.onClosed(nil)
	conn.onReconnect(nil)

	records := capturingHandler.snapshot()
	if len(records) != 4 {
		t.Fatalf("expected four log records, got: %d", len(records))
	}

	recordsWithErrorAttr := 0
	for _, record := range records {
		foundErrorAttr := false
		record.Attrs(func(attr slog.Attr) bool {
			if attr.Key != errorFieldKey {
				return true
			}

			foundErrorAttr = true

			attrErr, ok := attr.Value.Any().(error)
			if !ok {
				t.Errorf("expected error attribute to hold error type, got: %T", attr.Value.Any())

				return false
			}

			if !errors.Is(attrErr, producerErr) {
				t.Errorf("expected attr error to be %v, got %v", producerErr, attrErr)
			}

			return false
		})

		if foundErrorAttr {
			recordsWithErrorAttr++
		}
	}

	if recordsWithErrorAttr != 2 {
		t.Fatalf("expected two log records with %q attribute, got: %d", errorFieldKey, recordsWithErrorAttr)
	}

	if helper.calls != 2 {
		t.Errorf("unexpected helper calls: %d, expected: 2", helper.calls)
	}
}

type stubProducerService struct {
	onClosedErr    error
	onReconnectErr error
}

func (s *stubProducerService) Healthcheck(_ context.Context) bool {
	return true
}

func (s *stubProducerService) OnDisconnect(_ *nats.Conn, _ error) error {
	return nil
}

func (s *stubProducerService) OnReconnect(_ *nats.Conn) error {
	return s.onReconnectErr
}

func (s *stubProducerService) OnClosed(_ *nats.Conn) error {
	return s.onClosedErr
}

func (s *stubProducerService) Init(_ context.Context) error {
	return nil
}

func (s *stubProducerService) Run(_ context.Context) error {
	return nil
}

func (s *stubProducerService) Produce(_ context.Context, _ *nats.Msg) {}

func (s *stubProducerService) ProduceSync(_ context.Context, _ *nats.Msg) error {
	return nil
}
