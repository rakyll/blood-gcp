package main

import (
	"context"

	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"google.golang.org/protobuf/types/known/emptypb"
)

// proxy passes on the calls the tests make.
type proxy struct {
	pubsubpb.UnimplementedPublisherServer
	pubsubpb.UnimplementedSubscriberServer
	pub pubsubpb.PublisherClient
	sub pubsubpb.SubscriberClient
}

func (p *proxy) CreateTopic(ctx context.Context, r *pubsubpb.Topic) (*pubsubpb.Topic, error) {
	return p.pub.CreateTopic(ctx, r)
}

func (p *proxy) Publish(ctx context.Context, r *pubsubpb.PublishRequest) (*pubsubpb.PublishResponse, error) {
	return p.pub.Publish(ctx, r)
}

func (p *proxy) CreateSubscription(ctx context.Context, r *pubsubpb.Subscription) (*pubsubpb.Subscription, error) {
	return p.sub.CreateSubscription(ctx, r)
}

func (p *proxy) Acknowledge(ctx context.Context, r *pubsubpb.AcknowledgeRequest) (*emptypb.Empty, error) {
	return p.sub.Acknowledge(ctx, r)
}

func (p *proxy) ModifyAckDeadline(ctx context.Context, r *pubsubpb.ModifyAckDeadlineRequest) (*emptypb.Empty, error) {
	return p.sub.ModifyAckDeadline(ctx, r)
}

func (p *proxy) StreamingPull(s pubsubpb.Subscriber_StreamingPullServer) error {
	ctx, cancel := context.WithCancel(s.Context())
	defer cancel()
	up, err := p.sub.StreamingPull(ctx)
	if err != nil {
		return err
	}
	go func() {
		defer cancel()
		for {
			m, err := s.Recv()
			if err != nil || up.Send(m) != nil {
				return
			}
		}
	}()
	for {
		m, err := up.Recv()
		if err != nil {
			return err
		}
		if err := s.Send(m); err != nil {
			// Do not make the tests wait out the lease of a message that was lost on the way.
			for _, r := range m.ReceivedMessages {
				p.sub.ModifyAckDeadline(context.Background(), &pubsubpb.ModifyAckDeadlineRequest{Subscription: "projects/p/subscriptions/flaky", AckIds: []string{r.AckId}})
			}
			return err
		}
	}
}
