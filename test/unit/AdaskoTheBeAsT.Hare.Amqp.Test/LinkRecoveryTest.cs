using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Amqp.Test.Broker;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AwesomeAssertions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp.Test;

/// <summary>Verifies OASIS AMQP 1.0 link recovery (Part 2 §2.6.13) for publishers and consumers.</summary>
public sealed class LinkRecoveryTest
{
    private const int TestTimeout = 10_000;

    [Fact(Timeout = TestTimeout)]
    public async Task LinkSuspensionEchoesClosedFalseAndReusesLinkNameAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = new FakeBroker(ct);
        await using var client = broker.CreateClient();
        await using var publisher = await client.CreatePublisherAsync(
            new AmqpPublisherOptions
            {
                Address = AmqpAddress.Queue("orders"),
                LinkName = "stable-pub-1",
                LinkRecovery = true,
            },
            ct);

        publisher.LinkName.Should().Be("stable-pub-1");
        var firstAttach = broker.Connection.GetFrames(PerformativeCode.Attach).Single();
        var target = firstAttach[6].AsDescribed().Value.AsList();
        firstAttach[0].AsString().Should().Be("stable-pub-1");
        target[1].AsInt64().Should().Be(2, "unsettled-state durability");
        target[2].AsString().Should().Be("never");

        var firstLink = broker.Connection.GetLink("/queues/orders");
        broker.Connection.SuspendLink(firstLink.Channel, firstLink.Handle);

        while (broker.Connection.GetFrames(PerformativeCode.Attach).Count < 2)
        {
            await Task.Delay(5, ct);
        }

        var clientDetach = broker.Connection.GetFrames(PerformativeCode.Detach)[0];
        clientDetach[1].AsBoolean().Should().BeFalse("client must echo closed=false to preserve durable terminus");
        var secondAttach = broker.Connection.GetFrames(PerformativeCode.Attach)[1];
        secondAttach[0].AsString().Should().Be("stable-pub-1");
    }

    [Fact(Timeout = TestTimeout)]
    public async Task SenderRecoveryCompletesAlreadyAcceptedDeliveryWithoutResendingPayloadAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = new FakeBroker(ct)
        {
            AcceptsMessages = false,
        };
        byte[]? capturedTag = null;
        var attachCount = 0;
        var settledTransferSeen =
            new TaskCompletionSource<BrokerFrame>(TaskCreationOptions.RunContinuationsAsynchronously);

        broker.Interceptor = (
            connection,
            frame) =>
        {
            if (frame.Code == PerformativeCode.Attach)
            {
                attachCount++;
                if (attachCount == 1)
                {
                    return false;
                }

                // Second attach must include capturedTag in unsettled map; broker answers with Accepted!
                var clientUnsettled = frame[7].AsMap();
                clientUnsettled.Select(entry => entry.Key.AsBinary().ToArray())
                    .Should()
                    .ContainSingle(t => t.SequenceEqual(capturedTag!));

                var brokerUnsettled = new AmqpMap
                {
                    {
                        capturedTag!, BrokerFrame.Describe(PerformativeCode.Accepted)
                    },
                };
                ReplyAttachWithUnsettled(connection, frame, brokerUnsettled);
                return true;
            }

            if (frame.Code == PerformativeCode.Transfer
                && attachCount >= 2)
            {
                settledTransferSeen.TrySetResult(frame);
                return true;
            }

            return false;
        };

        await using var client = broker.CreateClient();
        await using var publisher = await client.CreatePublisherAsync(
            new AmqpPublisherOptions
            {
                Address = AmqpAddress.Queue("orders"),
                LinkRecovery = true,
            },
            ct);

        var publishTask = publisher.PublishAsync("payload-once"u8.ToArray(), ct).AsTask();
        while (broker.Connection.Messages.IsEmpty)
        {
            await Task.Delay(5, ct);
        }

        capturedTag = broker.Connection.Messages.Single().DeliveryTag;
        capturedTag.Should().NotBeNull();

        // Drop the connection before any Disposition is sent.
        broker.Connection.Transport.Broker.Close();

        // Publisher recovers and completes without resending payload!
        await publishTask.WaitAsync(ct);

        var settleTransfer = await settledTransferSeen.Task.WaitAsync(ct);
        settleTransfer[2].AsBinary().ToArray().Should().Equal(capturedTag);
        settleTransfer[4].AsBoolean().Should().BeTrue("settled=true");
        settleTransfer[8].AsBoolean().Should().BeTrue("resume=true");
        settleTransfer.Payload.Should().BeEmpty("already-accepted delivery is settled without payload");
    }

    [Fact(Timeout = TestTimeout)]
    public async Task SenderRecoveryResumesPartialDeliveryFromBrokerReceivedOffsetAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = new FakeBroker(ct)
        {
            AcceptsMessages = false,
        };
        byte[]? capturedTag = null;
        byte[]? originalEncoded = null;
        const ulong receivedOffset = 10;
        var attachCount = 0;
        var resumedTransfer = new TaskCompletionSource<BrokerFrame>(TaskCreationOptions.RunContinuationsAsynchronously);

        broker.Interceptor = (
            connection,
            frame) =>
        {
            if (frame.Code == PerformativeCode.Attach)
            {
                attachCount++;
                if (attachCount == 1)
                {
                    return false;
                }

                var brokerUnsettled = new AmqpMap
                {
                    {
                        capturedTag!, BrokerFrame.Describe(PerformativeCode.Received, 0u, receivedOffset)
                    },
                };
                ReplyAttachWithUnsettled(connection, frame, brokerUnsettled);
                return true;
            }

            if (frame.Code == PerformativeCode.Transfer
                && attachCount >= 2)
            {
                resumedTransfer.TrySetResult(frame);
                var link = connection.Links.Single(l => l.Channel == frame.Channel && l.IsClientSender);
                connection.Settle(link, (uint)frame[1].AsInt64(), last: null, PerformativeCode.Accepted);
                return true;
            }

            return false;
        };

        await using var client = broker.CreateClient();
        await using var publisher = await client.CreatePublisherAsync(
            new AmqpPublisherOptions
            {
                Address = AmqpAddress.Queue("orders"),
                LinkRecovery = true,
            },
            ct);

        var body = Encoding.UTF8.GetBytes("0123456789abcdefghijklmnopqrstuvwxyz");
        var publishTask = publisher.PublishAsync(body, ct).AsTask();
        while (broker.Connection.Messages.IsEmpty)
        {
            await Task.Delay(5, ct);
        }

        var firstMessage = broker.Connection.Messages.Single();
        capturedTag = firstMessage.DeliveryTag;
        originalEncoded = firstMessage.Encoded.ToArray();

        broker.Connection.Transport.Broker.Close();
        await publishTask.WaitAsync(ct);

        var resumed = await resumedTransfer.Task.WaitAsync(ct);
        resumed[2].AsBinary().ToArray().Should().Equal(capturedTag);
        resumed[8].AsBoolean().Should().BeTrue("resume=true");
        var state = resumed[7].AsDescribed();
        state.Descriptor.AsUInt64().Should().Be(PerformativeCode.Received);
        state.Value.AsList()[1].AsUInt64().Should().Be(receivedOffset);
        resumed.Payload.Should().Equal(originalEncoded[(int)receivedOffset..]);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task SenderRecoveryResendsDeliveryMissingFromBrokerUnsettledMapAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = new FakeBroker(ct)
        {
            AcceptsMessages = false,
        };
        var attachCount = 0;
        var resentTransfer = new TaskCompletionSource<BrokerFrame>(TaskCreationOptions.RunContinuationsAsynchronously);

        broker.Interceptor = (
            connection,
            frame) =>
        {
            if (frame.Code == PerformativeCode.Attach)
            {
                attachCount++;
                if (attachCount == 1)
                {
                    return false;
                }

                // Broker grants durable target with an empty unsettled map -> delivery never reached broker.
                ReplyAttachWithUnsettled(connection, frame, []);
                return true;
            }

            if (frame.Code == PerformativeCode.Transfer
                && attachCount >= 2)
            {
                resentTransfer.TrySetResult(frame);
                var link = connection.Links.Single(l => l.Channel == frame.Channel && l.IsClientSender);
                connection.Settle(link, (uint)frame[1].AsInt64(), last: null, PerformativeCode.Accepted);
                return true;
            }

            return false;
        };

        await using var client = broker.CreateClient();
        await using var publisher = await client.CreatePublisherAsync(
            new AmqpPublisherOptions
            {
                Address = AmqpAddress.Queue("orders"),
                LinkRecovery = true,
            },
            ct);

        var publishTask = publisher.PublishAsync("resend-me"u8.ToArray(), ct).AsTask();
        while (broker.Connection.Messages.IsEmpty)
        {
            await Task.Delay(5, ct);
        }

        var firstTag = broker.Connection.Messages.Single().DeliveryTag;
        broker.Connection.Transport.Broker.Close();
        await publishTask.WaitAsync(ct);

        var resent = await resentTransfer.Task.WaitAsync(ct);
        resent[2].AsBinary().ToArray().Should().Equal(firstTag);
        resent[8].IsNull.Should().BeTrue("fresh resend has resume=false/null");
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ReceiverRecoveryReconcilesOfflineSettlementWithoutRedeliveringToHandlerAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var time = new FakeTimeProvider();
        var broker = new FakeBroker(ct);
        var tag = new byte[]
        {
            0x11,
            0x22,
            0x33,
            0x44,
        };
        var handlerInvocations = 0;
        var handlerStarted = new TaskCompletionSource<AmqpDelivery>(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowHandlerFinish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var attachCount = 0;
        var secondAttachClientUnsettled =
            new TaskCompletionSource<AmqpMap>(TaskCreationOptions.RunContinuationsAsynchronously);

        broker.Interceptor = (
            connection,
            frame) =>
        {
            if (frame.Code != PerformativeCode.Attach)
            {
                return false;
            }

            attachCount++;
            if (attachCount == 1)
            {
                return false;
            }

            secondAttachClientUnsettled.TrySetResult(frame[7].AsMap());
            var brokerUnsettled = new AmqpMap
            {
                {
                    tag, AmqpValue.Null
                },
            };
            ReplyAttachWithUnsettled(connection, frame, brokerUnsettled);
            return true;
        };

        await using var client = broker.CreateClient(timeProvider: time);
        await using var consumer = await client.ConsumeAsync(
            new AmqpConsumerOptions("orders")
            {
                LinkName = "stable-con-1",
                LinkRecovery = true,
                SettleMode = AmqpSettleMode.Manual,
            },
            async (
                delivery,
                _) =>
            {
                Interlocked.Increment(ref handlerInvocations);
                handlerStarted.TrySetResult(delivery);
                await allowHandlerFinish.Task;
            },
            ct);

        broker.Connection.Deliver(
            broker.Connection.GetLink("/queues/orders"),
            new AmqpMessage("once"u8.ToArray()),
            deliveryTag: tag);
        var delivery = await handlerStarted.Task.WaitAsync(ct);

        // Drop the connection while handler is in flight; reconnect stays paused on FakeTimeProvider until we settle offline.
        broker.Connection.Transport.Broker.Close();
        await Task.Delay(30, ct);
        delivery.Accept();
        allowHandlerFinish.TrySetResult();
        time.Advance(TimeSpan.FromSeconds(1));

        var clientMap = await secondAttachClientUnsettled.Task.WaitAsync(ct);
        clientMap.Should().ContainSingle();
        clientMap.Single().Value.AsDescribed().Descriptor.AsUInt64().Should().Be(PerformativeCode.Accepted);

        // Broker sends resumed transfer for the same tag; client replies with Disposition(Accepted) without invoking handler again.
        var resumedLink = broker.Connection.GetLink("/queues/orders");
        while (resumedLink.Credit == 0)
        {
            await Task.Delay(5, ct);
        }

        var resumedId = broker.Connection.Deliver(
            resumedLink,
            new AmqpMessage("once"u8.ToArray()),
            deliveryTag: tag,
            isResumed: true);
        while (broker.Connection.GetFrames(PerformativeCode.Disposition).Count == 0)
        {
            await Task.Delay(5, ct);
        }

        var disposition = broker.Connection.GetFrames(PerformativeCode.Disposition).Single();
        disposition[1].AsInt64().Should().Be(resumedId);
        disposition[3].AsBoolean().Should().BeTrue();
        disposition[4].AsDescribed().Descriptor.AsUInt64().Should().Be(PerformativeCode.Accepted);
        Volatile.Read(ref handlerInvocations).Should().Be(1, "already-settled delivery must not run handler twice");
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ReceiverRecoveryRebindsInFlightHandlerAcrossReconnectAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = new FakeBroker(ct);
        var tag = new byte[]
        {
            0xAA,
            0xBB,
        };
        var handlerInvocations = 0;
        var received = new TaskCompletionSource<AmqpDelivery>(TaskCreationOptions.RunContinuationsAsynchronously);
        var attachCount = 0;

        broker.Interceptor = (
            connection,
            frame) =>
        {
            if (frame.Code != PerformativeCode.Attach)
            {
                return false;
            }

            attachCount++;
            if (attachCount == 1)
            {
                return false;
            }

            ReplyAttachWithUnsettled(
                connection,
                frame,
                new AmqpMap
                {
                    {
                        tag, AmqpValue.Null
                    },
                });
            return true;
        };

        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(
            new AmqpConsumerOptions("orders")
            {
                LinkRecovery = true,
                SettleMode = AmqpSettleMode.Manual,
            },
            (
                delivery,
                _) =>
            {
                Interlocked.Increment(ref handlerInvocations);
                received.TrySetResult(delivery);
                return ValueTask.CompletedTask;
            },
            ct);

        broker.Connection.Deliver(
            broker.Connection.GetLink("/queues/orders"),
            new AmqpMessage("work"u8.ToArray()),
            deliveryTag: tag);
        var delivery = await received.Task.WaitAsync(ct);

        // Connection drops while Manual delivery is still held unsettled by user code.
        broker.Connection.Transport.Broker.Close();
        while (broker.Connections.Count < 2
               || broker.Connection.Links.Count == 0)
        {
            await Task.Delay(5, ct);
        }

        var link2 = broker.Connection.GetLink("/queues/orders");
        while (link2.Credit == 0)
        {
            await Task.Delay(5, ct);
        }

        // Broker resumes delivery on new link with a different delivery-id (e.g. after sending another transfer or id=0).
        var resumedId = broker.Connection.Deliver(
            link2,
            new AmqpMessage("work"u8.ToArray()),
            deliveryTag: tag,
            isResumed: true);
        await Task.Delay(30, ct);
        Volatile.Read(ref handlerInvocations).Should().Be(1, "in-flight delivery must not be dispatched twice");

        // User settles the original AmqpDelivery -> must send Disposition on the NEW connection with the NEW delivery-id!
        delivery.Accept();
        while (broker.Connection.GetFrames(PerformativeCode.Disposition).Count == 0)
        {
            await Task.Delay(5, ct);
        }

        var disposition = broker.Connection.GetFrames(PerformativeCode.Disposition).Single();
        disposition[1].AsInt64().Should().Be(resumedId);
        disposition[4].AsDescribed().Descriptor.AsUInt64().Should().Be(PerformativeCode.Accepted);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ReceiverRecoveryResumesPartialMultiFrameDeliveryAcrossReconnectAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = new FakeBroker(ct);
        var tag = new byte[]
        {
            0x55,
            0x66,
        };
        var completedBodies = new ConcurrentQueue<string>();
        var messageArrived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var attachCount = 0;
        var secondAttachUnsettled =
            new TaskCompletionSource<AmqpMap>(TaskCreationOptions.RunContinuationsAsynchronously);

        broker.Interceptor = (
            connection,
            frame) =>
        {
            if (frame.Code != PerformativeCode.Attach)
            {
                return false;
            }

            attachCount++;
            if (attachCount == 1)
            {
                return false;
            }

            secondAttachUnsettled.TrySetResult(frame[7].AsMap());
            ReplyAttachWithUnsettled(
                connection,
                frame,
                new AmqpMap
                {
                    {
                        tag, AmqpValue.Null
                    },
                });
            return true;
        };

        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(
            new AmqpConsumerOptions("orders")
            {
                LinkRecovery = true,
            },
            (
                delivery,
                _) =>
            {
                completedBodies.Enqueue(Encoding.UTF8.GetString(delivery.Body.Span));
                messageArrived.TrySetResult();
                return ValueTask.CompletedTask;
            },
            ct);

        using var writer = new PooledBufferWriter();
        new AmqpMessage("hello-split-world"u8.ToArray()).Write(writer);
        var fullEncoded = writer.WrittenSpan.ToArray();
        var splitAt = fullEncoded.Length / 2;

        // Send ONLY the first frame (more=true), then drop the connection!
        var link1 = broker.Connection.GetLink("/queues/orders");
        broker.Connection.SendRaw(
            BrokerFrame.Encode(
                link1.Channel,
                PerformativeCode.Transfer,
                [link1.Handle, 0u, tag, 0u, false, true],
                fullEncoded[..splitAt]));
        await Task.Delay(30, ct);
        broker.Connection.Transport.Broker.Close();

        // Client re-attaches reporting Received(0, splitAt)!
        var reported = await secondAttachUnsettled.Task.WaitAsync(ct);
        var reportedState = reported.Single().Value.AsDescribed();
        reportedState.Descriptor.AsUInt64().Should().Be(PerformativeCode.Received);
        reportedState.Value.AsList()[1].AsUInt64().Should().Be((ulong)splitAt);

        // Broker sends the remaining bytes with resume=true, more=false!
        var link2 = broker.Connection.GetLink("/queues/orders");
        while (link2.Credit == 0)
        {
            await Task.Delay(5, ct);
        }

        broker.Connection.DeliverEncoded(
            link2,
            fullEncoded[splitAt..],
            isSettled: false,
            parts: 1,
            deliveryTag: tag,
            isResumed: true);
        await messageArrived.Task.WaitAsync(ct);

        completedBodies.Should().Equal("hello-split-world");
    }

    [Fact]
    public void LinkNameValidationRejectsWhitespace()
    {
        var pub = () => new AmqpPublisherOptions
        {
            LinkName = "   ",
        }.Validate();
        var con = () => new AmqpConsumerOptions("q")
        {
            LinkName = string.Empty,
        }.Validate();

        pub.Should().Throw<ArgumentException>();
        con.Should().Throw<ArgumentException>();
    }

    private static void ReplyAttachWithUnsettled(
        BrokerConnection connection,
        BrokerFrame clientAttach,
        AmqpMap unsettled) =>
        _ = connection.AcceptAttach(clientAttach, unsettled);
}
