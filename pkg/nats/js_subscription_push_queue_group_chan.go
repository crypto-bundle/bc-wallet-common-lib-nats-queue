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
	"time"

	"github.com/nats-io/nats.go"
)

type jsPushQueueGroupChanSubscription struct {
	e                      errorFormatterService
	jsNatsCtx              nats.JetStreamContext
	l                      *slog.Logger
	lh                     loggerHelperService
	natsSubs               *nats.Subscription
	natsConn               *nats.Conn
	msgChannel             chan *nats.Msg
	subjectName            string
	queueGroupName         string
	subscribeNatsOptions   []nats.SubOpt
	autoReSubscribeTimeout time.Duration
	autoReSubscribeCount   int
	autoReSubscribe        bool
}

func (s *jsPushQueueGroupChanSubscription) OnReconnect(newConn *nats.Conn) error {
	jsNatsCtx, err := newConn.JetStream()
	if err != nil {
		s.l.Error("OnReconnect - unable to make NATS jet-stream context",
			slog.String(SubjectTag, s.subjectName),
			slog.String(QueueGroupTag, s.queueGroupName),
		)

		return s.e.ErrorOnly(err)
	}

	s.jsNatsCtx = jsNatsCtx

	s.natsConn = newConn

	err = s.tryResubscribe()
	if err != nil {
		return err
	}

	return nil
}

func (s *jsPushQueueGroupChanSubscription) OnClosed(_ *nats.Conn) error {
	s.natsSubs = nil
	s.jsNatsCtx = nil
	s.natsConn = nil

	return nil
}

func (s *jsPushQueueGroupChanSubscription) OnDisconnect(conn *nats.Conn, err error) error {
	return s.onDisconnect(conn, err)
}

func (s *jsPushQueueGroupChanSubscription) Healthcheck(ctx context.Context) bool {
	if !s.natsConn.IsConnected() {
		s.l.Warn("lost NATS origin connection",
			slog.String(SubjectTag, s.subjectName),
			slog.String(QueueGroupTag, s.queueGroupName))

		return false
	}

	if !s.natsSubs.IsValid() {
		s.l.Warn("lost NATS subscription",
			slog.String(SubjectTag, s.subjectName),
			slog.String(QueueGroupTag, s.queueGroupName))

		return false
	}

	return true
}

func (s *jsPushQueueGroupChanSubscription) Init(ctx context.Context) error {
	jsNatsCtx, err := s.natsConn.JetStream()
	if err != nil {
		s.l.Error("unable to make NATS jet-stream context",
			slog.String(SubjectTag, s.subjectName),
			slog.String(QueueGroupTag, s.queueGroupName),
		)

		return s.e.ErrorOnly(err, "unable to make NATS jet-stream context")
	}

	s.jsNatsCtx = jsNatsCtx

	return nil
}

func (s *jsPushQueueGroupChanSubscription) Subscribe(ctx context.Context) error {
	subs, err := s.jsNatsCtx.ChanQueueSubscribe(s.subjectName, s.queueGroupName,
		s.msgChannel, s.subscribeNatsOptions...)
	if err != nil {
		s.l.Error("unable to make NATS chan-queue subscription",
			slog.String(SubjectTag, s.subjectName),
			slog.String(QueueGroupTag, s.queueGroupName),
		)

		return s.e.Errorf(err, "%s: unable to make NATS chan-queue subscription", s.subjectName)
	}

	s.natsSubs = subs

	return nil
}

func (s *jsPushQueueGroupChanSubscription) UnSubscribe() error {
	err := s.natsSubs.Drain()
	if err != nil {
		return s.e.ErrorOnly(err, "unable to drain NATS-subscription")
	}

	return nil
}

func (s *jsPushQueueGroupChanSubscription) onDisconnect(_ *nats.Conn, _ error) error {
	return nil
}

func (s *jsPushQueueGroupChanSubscription) tryResubscribe() error {
	if !s.autoReSubscribe {
		return nil
	}

	var err error = nil

	for i := range s.autoReSubscribeCount {
		subs, subsErr := s.jsNatsCtx.ChanQueueSubscribe(s.subjectName, s.queueGroupName,
			s.msgChannel, s.subscribeNatsOptions...)
		if subsErr != nil {
			s.l.Error("unable to re-subscribe", s.lh.ErrorAttr(subsErr),
				slog.Int(ResubscribeTag, i))

			err = subsErr

			time.Sleep(s.autoReSubscribeTimeout)

			continue
		}

		s.natsSubs = subs

		s.l.Info("re-subscription success")

		return nil
	}

	if err != nil {
		return s.e.ErrorOnly(err)
	}

	return nil
}

func newJsPushQueueGroupChanSubscriptionService(logFactorySvc loggerService,
	errFormatterSvc errorFormatterService,
	natsConn *nats.Conn,
	consumerCfg consumerConfigQueueGroup,
	msgChannel chan *nats.Msg,
	loggerHelper loggerHelperService,
) *jsPushQueueGroupChanSubscription {
	subOptions := []nats.SubOpt{
		nats.AckWait(consumerCfg.GetAckWaitTiming()),
	}

	if consumerCfg.GetBackOffTimings() != nil {
		subOptions = append(subOptions,
			nats.BackOff(consumerCfg.GetBackOffTimings()),
			nats.MaxDeliver(consumerCfg.GetMaxDeliveryCount()),
		)
	}

	return &jsPushQueueGroupChanSubscription{
		natsConn:  natsConn,
		natsSubs:  nil, // it will be set @ run stage
		jsNatsCtx: nil, // it will be set @ init stage

		subjectName:    consumerCfg.GetSubjectName(),
		queueGroupName: consumerCfg.GetQueueGroupName(),

		autoReSubscribe:        consumerCfg.IsAutoReSubscribeEnabled(),
		autoReSubscribeCount:   consumerCfg.GetAutoResubscribeCount(),
		autoReSubscribeTimeout: consumerCfg.GetAutoResubscribeDelay(),
		subscribeNatsOptions:   subOptions,

		msgChannel: msgChannel,
		lh:         loggerHelper,
		l: logFactorySvc.NewSlogLoggerEntryWithFields(
			slog.String(natsQueueEngineTag, QueueEngineJetStreamName),
			slog.String(natsFunctionalUnitTag, QueueProcessingUnitTypeSubscriptionName),
			slog.String(natsSubscriptionQueueType, QueueTypeGroupName),
			slog.String(natsSubscriptionType, SubscriptionTypePushName),
			slog.String(natsSubscriptionHandlerType, SubscriptionHandlerTypeChannelName),
		),
		e: errFormatterSvc,
	}
}
