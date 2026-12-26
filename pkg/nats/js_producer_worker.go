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

type ProducerWorkerTask func(msg nats.Msg) error

// jsProducerWorkerWrapper ...
type jsProducerWorkerWrapper struct {
	e                errorFormatterService
	natsProducerConn nats.JetStreamContext
	l                *slog.Logger
	lh               loggerHelperService
	msgChannel       <-chan *nats.Msg
	streamName       string
	subjects         []string
	num              uint16
}

func (ww *jsProducerWorkerWrapper) OnClosed(_ *nats.Conn) error {
	ww.natsProducerConn = nil

	return nil
}

func (ww *jsProducerWorkerWrapper) Init(_ context.Context, natsJsCtx nats.JetStreamContext) error {
	ww.natsProducerConn = natsJsCtx

	return nil
}

func (ww *jsProducerWorkerWrapper) Run(ctx context.Context) {
	for {
		select {
		case v := <-ww.msgChannel:
			err := ww.publishMsg(v)
			if err != nil {
				ww.l.Error("unable to send message to broker service", ww.lh.ErrorAttr(err))
			}

		case <-ctx.Done():
			ww.l.Info("received close worker message")

			return
		}
	}
}

func (ww *jsProducerWorkerWrapper) PublishMsg(v *nats.Msg) error {
	return ww.publishMsg(v)
}

func (ww *jsProducerWorkerWrapper) publishMsg(v *nats.Msg) error {
	pubAck, err := ww.natsProducerConn.PublishMsg(v)
	if err != nil {
		return ww.e.ErrorOnly(err)
	}

	if pubAck == nil {
		ww.l.Error("received nil pubAck", ww.lh.ErrorAttr(ErrNilPubAck))

		return ErrNilPubAck
	}

	return nil
}

func newJsProducerWorker(logFactorySvc loggerService,
	errFmtSvc errorFormatterService,
	workerNum uint32,
	msgChannel chan *nats.Msg,
	streamName string,
	subjects []string,
	loggerHelper loggerHelperService,
) *jsProducerWorkerWrapper {
	return &jsProducerWorkerWrapper{
		l: logFactorySvc.NewSlogLoggerEntryWithFields(
			slog.String(natsFunctionalUnitTag, QueueProcessingUnitTypeWorkerName),
		),
		lh:               loggerHelper,
		e:                errFmtSvc,
		msgChannel:       msgChannel,
		streamName:       streamName,
		subjects:         subjects,
		natsProducerConn: nil, // will be filled @ init stage
		num:              uint16(workerNum),
	}
}
