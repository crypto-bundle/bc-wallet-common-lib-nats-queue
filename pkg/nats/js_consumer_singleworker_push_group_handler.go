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
	"log/slog"

	"github.com/nats-io/nats.go"
)

// jsPushTypeQueueGroupConsumer is a minimal Worker implementation that simply wraps...
type jsConsumerPushQueueGroupSingeWorker struct {
	l  *slog.Logger
	lh loggerHelperService
	e  errorFormatterService

	subscriptionSvc subscriptionService

	worker *jsConsumerWorkerWrapper
}

func (wp *jsConsumerPushQueueGroupSingeWorker) OnReconnect(conn *nats.Conn) error {
	err := wp.subscriptionSvc.OnReconnect(conn)
	if err != nil {
		return wp.e.ErrorNoWrap(err)
	}

	return nil
}

func (wp *jsConsumerPushQueueGroupSingeWorker) OnDisconnect(conn *nats.Conn, err error) error {
	retErr := wp.subscriptionSvc.OnDisconnect(conn, err)
	if retErr != nil {
		return wp.e.ErrorNoWrap(retErr)
	}

	return nil
}

func (wp *jsConsumerPushQueueGroupSingeWorker) OnClosed(conn *nats.Conn) error {
	defer func() {
		wp.subscriptionSvc = nil
	}()

	err := wp.subscriptionSvc.OnClosed(conn)
	if err != nil {
		wp.l.Error("unable to call onClosed callback", wp.lh.ErrorAttr(err))

		return wp.e.ErrorNoWrap(err)
	}

	return nil
}

func (wp *jsConsumerPushQueueGroupSingeWorker) Init(ctx context.Context) error {
	err := wp.subscriptionSvc.Init(ctx)
	if err != nil {
		return wp.e.ErrorNoWrap(err)
	}

	return nil
}

func (wp *jsConsumerPushQueueGroupSingeWorker) Healthcheck(ctx context.Context) bool {
	return wp.subscriptionSvc.Healthcheck(ctx)
}

func (wp *jsConsumerPushQueueGroupSingeWorker) Run(ctx context.Context) error {
	err := wp.subscriptionSvc.Subscribe(ctx)
	if err != nil {
		return wp.e.ErrorNoWrap(err)
	}

	go func() {
		<-ctx.Done()

		err = wp.subscriptionSvc.UnSubscribe()
		if err != nil {
			wp.l.Error("unable to unSubscribe", wp.lh.ErrorAttr(err))
		}
	}()

	return nil
}

// The loggerHelperService is a required dependency and must not be nil:
// it is stored directly and used for error attribute formatting during logging.
func NewJsConsumerPushQueueGroupSingeWorker(loggerFactorySvc loggerService,
	errFormatterSvc errorFormatterService,
	natsConn *nats.Conn,
	consumerCfg consumerConfigQueueGroup,
	handler consumerHandler,
	loggerHelper loggerHelperService,
) *jsConsumerPushQueueGroupSingeWorker {
	requeueDelays := consumerCfg.GetNakDelayTimings()

	workerWrapper := &jsConsumerWorkerWrapper{
		msgChannel: nil, // cuz channel-less single-worker worker pool
		l: loggerFactorySvc.NewSlogLoggerEntryWithFields(
			slog.String(natsFunctionalUnitTag, QueueProcessingUnitTypeWorkerName),
		),
		lh:                loggerHelper,
		handler:           handler,
		reQueueDelay:      requeueDelays,
		reQueueDelayCount: uint64(len(requeueDelays) - 1),
	}

	subscriptionSvc := newJsPushQueueGroupHandlerSubscription(loggerFactorySvc, errFormatterSvc,
		natsConn, consumerCfg,
		workerWrapper.ProcessMsg, loggerHelper)

	worker := &jsConsumerPushQueueGroupSingeWorker{
		e: errFormatterSvc,
		l: loggerFactorySvc.NewSlogLoggerEntryWithFields(
			slog.String(natsFunctionalUnitTag, QueueProcessingUnitTypeSingleWorkerName),
		),
		lh:              loggerHelper,
		subscriptionSvc: subscriptionSvc,
		worker:          workerWrapper,
	}

	return worker
}
