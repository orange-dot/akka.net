//-----------------------------------------------------------------------
// <copyright file="ClusterSingletonHandOverWhileUpSpec.cs" company="Akka.NET Project">
//     Copyright (C) 2009-2022 Lightbend Inc. <http://www.lightbend.com>
//     Copyright (C) 2013-2025 .NET Foundation <https://github.com/akkadotnet/akka.net>
// </copyright>
//-----------------------------------------------------------------------

#nullable enable
using System;
using System.Linq;
using System.Threading.Tasks;
using Akka.Actor;
using Akka.Cluster.Tools.Singleton;
using Akka.Configuration;
using Akka.TestKit;
using FluentAssertions;
using Xunit;

namespace Akka.Cluster.Tools.Tests.Singleton
{
    /// <summary>
    /// While a cluster forms, two leaders with different views can assign conflicting up-numbers. Two nodes then start
    /// the same singleton, and the younger one hands over although it stays in the cluster. That node must still be able
    /// to run the singleton later.
    /// </summary>
    public class ClusterSingletonHandOverWhileUpSpec : AkkaSpec
    {
        private static readonly Config SpecConfig = ConfigurationFactory.ParseString("""
            akka.loglevel = INFO
            akka.actor.provider = "cluster"
            akka.cluster.split-brain-resolver.stable-after = 20s
            akka.remote.dot-netty.tcp {
              hostname = "127.0.0.1"
              port = 0
            }
            """);

        private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

        private readonly ActorSystem _first;
        private readonly ActorSystem _second;
        private readonly TestProbe _probe;

        public ClusterSingletonHandOverWhileUpSpec(ITestOutputHelper output) : base(SpecConfig, output)
        {
            _first = ActorSystem.Create(Sys.Name, Sys.Settings.Config);
            _second = ActorSystem.Create(Sys.Name, Sys.Settings.Config);
            InitializeLogger(_first);
            InitializeLogger(_second);
            _probe = CreateTestProbe();
        }

        [Theory(DisplayName = "ClusterSingletonManager should run the singleton again when it handed over while Up and becomes the oldest later")]
        [InlineData(false)]
        [InlineData(true)]
        public async Task Should_run_singleton_again_When_it_handed_over_while_Up(bool oldestChangedDuringHandOver)
        {
            await FormClusterAsync();
            await ExpectAsync(new Started(AddressOf(_first)));

            // the second node turns out to be older, both nodes stay Up
            var second = SelfMember(_second);
            var older = second.CopyUp(0);
            if (oldestChangedDuringHandOver)
            {
                TellBuffer(_second, new ClusterEvent.MemberUp(older));
                await ExpectAsync(new Stopping(AddressOf(_first)));
                TellBuffer(_first, new ClusterEvent.MemberUp(older));
            }
            else
            {
                TellBuffer(_first, new ClusterEvent.MemberUp(older));
                TellBuffer(_second, new ClusterEvent.MemberUp(older));
                await ExpectAsync(new Stopping(AddressOf(_first)));
            }

            await ExpectAsync(new Stopped(AddressOf(_first), Graceful: true));
            await ExpectAsync(new Started(AddressOf(_second)));

            // now the first node is the oldest again, it must ask for the singleton and start it after the other one stopped
            var removed = older.Copy(MemberStatus.Leaving).Copy(MemberStatus.Exiting).Copy(MemberStatus.Removed);
            foreach (var sys in new[] { _first, _second })
            {
                TellBuffer(sys, new ClusterEvent.MemberRemoved(removed, MemberStatus.Exiting));
                TellBuffer(sys, new ClusterEvent.MemberUp(second));
            }

            await ExpectAsync(new Stopping(AddressOf(_second)));
            await ExpectAsync(new Stopped(AddressOf(_second), Graceful: true));
            await ExpectAsync(new Started(AddressOf(_first)));

            // the earlier hand-over must not let the first node exit before the singleton has stopped
            var shutdown = CoordinatedShutdown.Get(_first).Run(CoordinatedShutdown.ClusterLeavingReason.Instance);
            await ExpectAsync(new Stopping(AddressOf(_first)));
            await ExpectAsync(new Stopped(AddressOf(_first), Graceful: true));
            await ExpectAsync(new Started(AddressOf(_second)));
            await shutdown.WaitAsync(TimeSpan.FromSeconds(30));
        }

        [Fact(DisplayName = "ClusterSingletonManager should hand over to the current oldest when the node it offered the singleton to was replaced")]
        public async Task Should_hand_over_to_current_oldest_When_the_new_oldest_was_replaced()
        {
            // the oldest node: only answers the hand-over messages, and the test decides when it has the singleton
            var third = ActorSystem.Create(Sys.Name, Sys.Settings.Config);
            try
            {
                InitializeLogger(third);
                var peer = CreateTestProbe();
                var peerRef = peer.Ref;
                third.ActorOf(Props.Create(() => new Forwarder(peerRef)), "echo");
                Cluster.Get(third).Join(AddressOf(third));
                await AwaitAssertAsync(() => SelfMember(third).Status.Should().Be(MemberStatus.Up), TimeSpan.FromSeconds(20));
                await FormClusterAsync(third);

                // the first node takes the singleton
                TellBuffer(_first, new ClusterEvent.MemberUp(SelfMember(_first).CopyUp(0)));
                await peer.ExpectMsgAsync<HandOverToMe>(Timeout);
                peer.Reply(HandOverDone.Instance);
                await ExpectAsync(new Started(AddressOf(_first)));

                // It offers the singleton to the second node, which never answers because it isn't the oldest.
                // The third node is the oldest, and it runs the singleton already.
                TellBuffer(_first, new ClusterEvent.MemberUp(SelfMember(_second).CopyUp(-1)));
                await peer.ExpectMsgAsync<TakeOverFromMe>(TimeSpan.FromSeconds(5));
                peer.Reply(HandOverToMe.Instance);
                await ExpectAsync(new Stopping(AddressOf(_first)));
                await ExpectAsync(new Stopped(AddressOf(_first), Graceful: true));
                await peer.FishForMessageAsync(m => m is HandOverDone, Timeout);
            }
            finally
            {
                await ShutdownAsync(third);
            }
        }

        private async Task FormClusterAsync(ActorSystem? seed = null)
        {
            foreach (var sys in new[] { _first, _second })
            {
                var probe = _probe.Ref;
                sys.ActorOf(ClusterSingletonManager.Props(
                    Props.Create(() => new SlowStoppingSingleton(probe)),
                    Stop.Instance,
                    ClusterSingletonManagerSettings.Create(sys)), "echo");

                Cluster.Get(sys).Join(AddressOf(seed ?? _first));
                await AwaitAssertAsync(() => SelfMember(sys).Status.Should().Be(MemberStatus.Up), TimeSpan.FromSeconds(20));
            }

            await AwaitAssertAsync(() =>
            {
                foreach (var sys in new[] { _first, _second })
                    Cluster.Get(sys).State.Members.Count(m => m.Status == MemberStatus.Up).Should().Be(seed == null ? 2 : 3);
            }, TimeSpan.FromSeconds(20));
        }

        private async Task ExpectAsync(object expected)
        {
            (await _probe.ExpectMsgAsync<object>(Timeout)).Should().Be(expected);
        }

        // the OldestChangedBuffer is the first unnamed child of the singleton manager
        private static void TellBuffer(ActorSystem sys, ClusterEvent.IMemberEvent evt) =>
            sys.ActorSelection("/user/echo/$a").Tell(evt);

        private static Address AddressOf(ActorSystem sys) => Cluster.Get(sys).SelfAddress;

        private static Member SelfMember(ActorSystem sys) => Cluster.Get(sys).SelfMember;

        protected override void AfterAll()
        {
            base.AfterAll();
            Shutdown(_first);
            Shutdown(_second);
        }

        private sealed record Started(Address Node);

        private sealed record Stopping(Address Node);

        private sealed record Stopped(Address Node, bool Graceful);

        /// <summary>
        /// Stands in for the singleton manager of a node: passes its messages to the test, and sends the replies as that node.
        /// </summary>
        private sealed class Forwarder : ReceiveActor
        {
            private IActorRef _manager = ActorRefs.Nobody;

            public Forwarder(IActorRef probe)
            {
                Receive<object>(m =>
                {
                    if (Sender.Equals(probe))
                    {
                        _manager.Tell(m);
                        return;
                    }

                    _manager = Sender;
                    probe.Tell(m);
                });
            }
        }

        private sealed class Stop
        {
            public static readonly Stop Instance = new();
        }

        /// <summary>
        /// Needs some time to stop, like a shard coordinator. Graceful is false when it was stopped before it was done.
        /// </summary>
        private sealed class SlowStoppingSingleton : ReceiveActor, IWithTimers
        {
            private readonly IActorRef _probe;
            private readonly Address _node = Cluster.Get(Context.System).SelfAddress;
            private bool _graceful;

            public ITimerScheduler Timers { get; set; } = null!;

            public SlowStoppingSingleton(IActorRef probe)
            {
                _probe = probe;
                Receive<Stop>(_ =>
                {
                    _probe.Tell(new Stopping(_node));
                    Timers.StartSingleTimer("stop", "done", TimeSpan.FromSeconds(1));
                });
                Receive<string>(_ =>
                {
                    _graceful = true;
                    Context.Stop(Self);
                });
            }

            protected override void PreStart() => _probe.Tell(new Started(_node));

            protected override void PostStop() => _probe.Tell(new Stopped(_node, _graceful));
        }
    }
}
