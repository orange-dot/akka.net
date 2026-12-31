//-----------------------------------------------------------------------
// <copyright file="ShardRegionChangedUpNumberSpec.cs" company="Akka.NET Project">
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
using Xunit;

namespace Akka.Cluster.Sharding.Tests
{
    /// <summary>
    /// The up-number of a member can change while a cluster forms. The region must then not keep looking for the
    /// coordinator on that member after it left. See https://github.com/akkadotnet/akka.net/issues/8585.
    /// </summary>
    public sealed class ShardRegionChangedUpNumberSpec : AkkaSpec
    {
        private static Config SpecConfig =>
            ConfigurationFactory.ParseString(@"
                akka.loglevel = DEBUG
                akka.actor.provider = cluster
                akka.remote.dot-netty.tcp.hostname = 127.0.0.1
                akka.remote.dot-netty.tcp.port = 0
                akka.cluster.sharding.retry-interval = 200ms")
                .WithFallback(ClusterSharding.DefaultConfig())
                .WithFallback(ClusterSingleton.DefaultConfig());

        private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(5);

        private sealed class MessageExtractor : IMessageExtractor
        {
            public string? EntityId(object message) => message as string;
            public object? EntityMessage(object message) => message;
            public string? ShardId(object message) => message as string;
            public string ShardId(string entityId, object? messageHint = null) => entityId;
        }

        // The node under test never joins, so the only cluster events are the ones that the test sends.
        public ShardRegionChangedUpNumberSpec(ITestOutputHelper output) : base(SpecConfig, output)
        {
        }

        // The new up-number arrives with a MemberUp, or together with the removal when both changed in one gossip.
        [Theory(DisplayName = "ShardRegion should not look for the coordinator on a member that left after its up-number changed")]
        [InlineData(true)]
        [InlineData(false)]
        public async Task Should_register_at_the_oldest_member_When_a_removed_member_had_changed_its_up_number(bool upNumberSeenBefore)
        {
            var (a, b, c) = (Peer(1, 5), Peer(2, 3), Peer(3, 4));
            var self = CreateMember(Cluster.Get(Sys).SelfUniqueAddress, 10);
            var coordinator = CreateTestProbe();
            var region = await StartRegionAsync(coordinator);

            foreach (var member in new[] { b, c, a, self })
                region.Tell(new ClusterEvent.MemberUp(member));
            var changed = a.CopyUp(2);
            if (upNumberSeenBefore)
                region.Tell(new ClusterEvent.MemberUp(changed));
            foreach (var member in new[] { changed, b, c })
                region.Tell(new ClusterEvent.MemberRemoved(member.Copy(MemberStatus.Down).Copy(MemberStatus.Removed), MemberStatus.Down));

            // this node is the only one left, so the region must register here
            await coordinator.ExpectMsgAsync<ShardCoordinator.Register>(Timeout);
        }

        [Fact(DisplayName = "ShardRegion should not look for the coordinator on a leaving member whose up-number grew")]
        public async Task Should_register_at_the_oldest_member_When_a_leaving_member_has_a_higher_up_number()
        {
            // When gossips are merged, Leaving wins over Up. The up-number can be higher then.
            var (a, b) = (Peer(1, 2), Peer(2, 4));
            var self = CreateMember(Cluster.Get(Sys).SelfUniqueAddress, 3);
            var coordinator = CreateTestProbe();
            var region = await StartRegionAsync(coordinator);

            foreach (var member in new[] { a, self, b })
                region.Tell(new ClusterEvent.MemberUp(member));
            region.Tell(new ClusterEvent.MemberLeft(a.CopyUp(5).Copy(MemberStatus.Leaving)));

            await coordinator.ExpectMsgAsync<ShardCoordinator.Register>(Timeout);
        }

        private async Task<IActorRef> StartRegionAsync(TestProbe coordinator)
        {
            var region = Sys.ActorOf(ShardRegion.Props(
                "changed-up-number",
                _ => Props.Empty,
                ClusterShardingSettings.Create(Sys),
                coordinator.Ref.Path.ToStringWithoutAddress(),
                new MessageExtractor(),
                PoisonPill.Instance,
                null));
            await AwaitSubscribedAsync(region);
            return region;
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
    }
}
