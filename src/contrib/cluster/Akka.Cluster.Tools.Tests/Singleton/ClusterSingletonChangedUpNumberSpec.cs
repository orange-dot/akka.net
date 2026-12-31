//-----------------------------------------------------------------------
// <copyright file="ClusterSingletonChangedUpNumberSpec.cs" company="Akka.NET Project">
//     Copyright (C) 2009-2022 Lightbend Inc. <http://www.lightbend.com>
//     Copyright (C) 2013-2025 .NET Foundation <https://github.com/akkadotnet/akka.net>
// </copyright>
//-----------------------------------------------------------------------

#nullable enable
using System;
using System.Collections.Immutable;
using System.Threading.Tasks;
using Akka.Actor;
using Akka.Cluster.Tools.Singleton;
using Akka.Configuration;
using Akka.TestKit;
using Akka.Util;
using FluentAssertions;
using Xunit;

namespace Akka.Cluster.Tools.Tests.Singleton
{
    /// <summary>
    /// The up-number of a member can change while a cluster forms. The sets that are sorted by age must not keep the
    /// entry with the old up-number, because nothing removes it when the node leaves.
    /// See https://github.com/akkadotnet/akka.net/issues/8585.
    /// </summary>
    public sealed class ClusterSingletonChangedUpNumberSpec : AkkaSpec
    {
        private static readonly Config SpecConfig = ConfigurationFactory.ParseString("""
            akka.loglevel = INFO
            akka.actor.provider = "cluster"
            akka.remote.dot-netty.tcp {
              hostname = "127.0.0.1"
              port = 0
            }
            """).WithFallback(ClusterSingleton.DefaultConfig());

        private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(5);

        // The node under test never joins, so the only cluster events are the ones that the test sends.
        public ClusterSingletonChangedUpNumberSpec(ITestOutputHelper output) : base(SpecConfig, output)
        {
        }

        // The new up-number arrives with a MemberUp, or together with the removal when both changed in one gossip.
        [Theory(DisplayName = "OldestChangedBuffer should forget a member that leaves after its up-number changed")]
        [InlineData(true)]
        [InlineData(false)]
        public async Task Should_not_report_removed_member_as_oldest_When_its_up_number_changed(bool upNumberSeenBefore)
        {
            var (a, b, c) = (Peer(1, 5), Peer(2, 3), Peer(3, 4));
            var parent = CreateTestProbe();
            var buffer = await parent.ChildActorOfAsync(Props.Create(() => new OldestChangedBuffer(string.Empty, false)));

            buffer.Tell(OldestChangedBuffer.GetNext.Instance);
            (await parent.ExpectMsgAsync<OldestChangedBuffer.InitialOldestState>(Timeout)).Oldest.Should().BeEmpty();

            async Task ExpectOldestAsync(Member? oldest)
            {
                buffer.Tell(OldestChangedBuffer.GetNext.Instance);
                Assert.Equal(oldest?.UniqueAddress, (await parent.ExpectMsgAsync<OldestChangedBuffer.OldestChanged>(Timeout)).NewOldest);
            }

            foreach (var member in new[] { b, c, a })
                buffer.Tell(new ClusterEvent.MemberUp(member));
            await ExpectOldestAsync(b);

            var changed = a.CopyUp(2);
            if (upNumberSeenBefore)
            {
                buffer.Tell(new ClusterEvent.MemberUp(changed));
                await ExpectOldestAsync(a);
                buffer.Tell(Removed(changed));
                await ExpectOldestAsync(b);
            }
            else
            {
                buffer.Tell(Removed(changed));
            }

            buffer.Tell(Removed(b));
            await ExpectOldestAsync(c);
            buffer.Tell(Removed(c));
            await ExpectOldestAsync(null);
        }

        [Fact(DisplayName = "OldestChangedBuffer should sort a member only by its latest up-number")]
        public async Task Should_report_next_member_as_oldest_When_the_up_number_of_the_oldest_grows()
        {
            var (a, b, c) = (Peer(1, 2), Peer(2, 3), Peer(3, 4));
            var parent = CreateTestProbe();
            var buffer = await parent.ChildActorOfAsync(Props.Create(() => new OldestChangedBuffer(string.Empty, false)));
            buffer.Tell(OldestChangedBuffer.GetNext.Instance);
            await parent.ExpectMsgAsync<OldestChangedBuffer.InitialOldestState>(Timeout);

            foreach (var member in new[] { b, c, a, a.CopyUp(5) })
                buffer.Tell(new ClusterEvent.MemberUp(member));

            foreach (var oldest in new[] { b, a, b })
            {
                buffer.Tell(OldestChangedBuffer.GetNext.Instance);
                Assert.Equal(oldest.UniqueAddress, (await parent.ExpectMsgAsync<OldestChangedBuffer.OldestChanged>(Timeout)).NewOldest);
            }
        }

        [Theory(DisplayName = "ClusterSingletonProxy should not look for the singleton on a member that left after its up-number changed")]
        [InlineData(true)]
        [InlineData(false)]
        public async Task Should_find_singleton_When_a_removed_member_had_changed_its_up_number(bool upNumberSeenBefore)
        {
            var (a, b, c) = (Peer(1, 5), Peer(2, 3), Peer(3, 4));
            var self = CreateMember(Cluster.Get(Sys).SelfUniqueAddress, 10);
            Sys.ActorOf(Props.Create(() => new Manager()), "manager");
            var proxy = Sys.ActorOf(ClusterSingletonProxy.Props("/user/manager", ClusterSingletonProxySettings.Create(Sys)), "proxy");
            await AwaitSubscribedAsync(proxy);

            foreach (var member in new[] { b, c, a, self })
                proxy.Tell(new ClusterEvent.MemberUp(member));
            var changed = a.CopyUp(2);
            if (upNumberSeenBefore)
                proxy.Tell(new ClusterEvent.MemberUp(changed));
            foreach (var member in new[] { changed, b, c })
                proxy.Tell(Removed(member));

            // this node is the only one left, so the singleton must be found here
            proxy.Tell("hello", TestActor);
            await ExpectMsgAsync("hello", Timeout);
        }

        /// <summary>
        /// Completes when the actor has its initial cluster state in the mailbox, which would replace the members from the test.
        /// </summary>
        private async Task AwaitSubscribedAsync(IActorRef actor)
        {
            await actor.Ask<ActorIdentity>(new Identify(null), Timeout);
            var probe = CreateTestProbe();
            Cluster.Get(Sys).Subscribe(probe.Ref, typeof(ClusterEvent.IMemberEvent));
            await probe.ExpectMsgAsync<ClusterEvent.CurrentClusterState>(Timeout);
        }

        // Nothing listens on these ports.
        private Member Peer(int port, int upNumber) =>
            CreateMember(new UniqueAddress(new Address("akka.tcp", Sys.Name, "127.0.0.1", port), port), upNumber);

        private static Member CreateMember(UniqueAddress node, int upNumber) =>
            Member.Create(node, upNumber, MemberStatus.Up, ImmutableHashSet<string>.Empty, AppVersion.Zero);

        private static ClusterEvent.MemberRemoved Removed(Member member) =>
            new(member.Copy(MemberStatus.Down).Copy(MemberStatus.Removed), MemberStatus.Down);

        private sealed class Manager : ReceiveActor
        {
            public Manager() => Context.ActorOf(Props.Create(() => new Echo()), "singleton");
        }

        private sealed class Echo : ReceiveActor
        {
            public Echo() => ReceiveAny(m => Sender.Tell(m));
        }
    }
}
