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

        // until a node that leaves or is downed has been removed
        private static readonly TimeSpan RemovalTimeout = TimeSpan.FromSeconds(30);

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
            await FormClusterAsync(_first, _second);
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
            foreach (var sys in new[] { _first, _second })
            {
                TellBuffer(sys, Removed(older));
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
            var (third, peer) = CreateThird();
            try
            {
                await FormClusterAsync(third, _first, _second);
                await StartSingletonOnFirstAsync(peer);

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

        [Theory(DisplayName = "ClusterSingletonManager should stop the singleton before the next oldest starts it when the new oldest goes away without taking over")]
        [InlineData(false)]
        [InlineData(true)]
        public async Task Should_stop_singleton_first_When_the_new_oldest_goes_away(bool downed)
        {
            // the oldest node, it doesn't answer when the singleton is offered to it
            var (third, peer) = CreateThird();
            try
            {
                await FormClusterAsync(third, _second, _first);
                var older = new[] { SelfMember(_second), SelfMember(third) };

                // the first node doesn't see the older nodes, so it starts the singleton
                foreach (var member in older)
                    TellBuffer(_first, Removed(member));
                await peer.ExpectMsgAsync<HandOverToMe>(Timeout);
                peer.Reply(HandOverDone.Instance);
                await ExpectAsync(new Started(AddressOf(_first)));

                // now it sees them
                foreach (var member in Enumerable.Reverse(older))
                    TellBuffer(_first, new ClusterEvent.MemberUp(member));
                await peer.ExpectMsgAsync<TakeOverFromMe>(Timeout);

                // The second node is the next oldest, and doesn't know that the first one runs the singleton. It only waits
                // until the removal margin has passed.
                if (downed)
                    Cluster.Get(_second).Down(AddressOf(third));
                else
                    Cluster.Get(third).Leave(AddressOf(third));

                await ExpectAsync(new Stopping(AddressOf(_first)), RemovalTimeout);
                await ExpectAsync(new Stopped(AddressOf(_first), Graceful: true));
                await ExpectAsync(new Started(AddressOf(_second)));
            }
            finally
            {
                await ShutdownAsync(third);
            }
        }

        [Fact(DisplayName = "ClusterSingletonManager should stop the singleton when a node that it offered the singleton to earlier is removed")]
        public async Task Should_stop_singleton_When_a_replaced_oldest_is_removed()
        {
            // the oldest node, it waits for the second one and doesn't answer the first one
            var (third, peer) = CreateThird();
            try
            {
                await FormClusterAsync(third, _first, _second);
                await StartSingletonOnFirstAsync(peer);

                // offered to the second node, then to the third one
                TellBuffer(_first, new ClusterEvent.MemberUp(SelfMember(_second).CopyUp(-1)));
                await peer.ExpectMsgAsync<TakeOverFromMe>(TimeSpan.FromSeconds(5));

                Cluster.Get(_first).Down(AddressOf(_second));
                await ExpectAsync(new Stopping(AddressOf(_first)), RemovalTimeout);
                await ExpectAsync(new Stopped(AddressOf(_first), Graceful: true));
            }
            finally
            {
                await ShutdownAsync(third);
            }
        }

        [Fact(DisplayName = "ClusterSingletonManager should not confirm a hand-over to a third node while the node it handed over to may run the singleton")]
        public async Task Should_not_confirm_hand_over_When_another_node_has_the_singleton()
        {
            var (third, _) = CreateThird();
            try
            {
                await FormClusterAsync(_first, _second, third);
                await ExpectAsync(new Started(AddressOf(_first)));

                var older = SelfMember(_second).CopyUp(0);
                TellBuffer(_first, new ClusterEvent.MemberUp(older));
                TellBuffer(_second, new ClusterEvent.MemberUp(older));
                await ExpectAsync(new Stopping(AddressOf(_first)));
                await ExpectAsync(new Stopped(AddressOf(_first), Graceful: true));
                await ExpectAsync(new Started(AddressOf(_second)));

                // The third node becomes the oldest. It has not seen that the second one was, so it asks the first one.
                TellBuffer(_first, new ClusterEvent.MemberUp(SelfMember(third).CopyUp(-1)));
                var fromThird = CreateTestProbe(third);
                RequestHandOver(third, fromThird);
                await fromThird.ExpectNoMsgAsync(TimeSpan.FromSeconds(1));

                // the node that has the singleton can still repeat its request
                var fromSecond = CreateTestProbe(_second);
                RequestHandOver(_second, fromSecond);
                await fromSecond.ExpectMsgAsync<HandOverDone>(Timeout);

                // and the third one gets the confirmation when the second one can't run the singleton any more
                Cluster.Get(_first).Down(AddressOf(_second));
                await AwaitAssertAsync(async () =>
                {
                    RequestHandOver(third, fromThird);
                    await fromThird.ExpectMsgAsync<HandOverDone>(TimeSpan.FromSeconds(1));
                }, RemovalTimeout);
            }
            finally
            {
                await ShutdownAsync(third);
            }
        }

        [Fact(DisplayName = "ClusterSingletonManager should ask the node that became the oldest during its hand-over to another node")]
        public async Task Should_ask_the_oldest_When_it_changed_during_the_hand_over_to_another_node()
        {
            var (third, peer) = CreateThird();
            try
            {
                await FormClusterAsync(_first, _second, third);
                await ExpectAsync(new Started(AddressOf(_first)));

                // the second node asks for the singleton, and the first one sees at that moment that the third is the oldest
                var oldest = SelfMember(third).CopyUp(-1);
                TellBuffer(_second, new ClusterEvent.MemberUp(SelfMember(_second).CopyUp(0)));
                await ExpectAsync(new Stopping(AddressOf(_first)));
                TellBuffer(_first, new ClusterEvent.MemberUp(oldest));
                await ExpectAsync(new Stopped(AddressOf(_first), Graceful: true));
                await ExpectAsync(new Started(AddressOf(_second)));

                await CreateEventFilter(_first).Info(contains: "Member removed").ExpectOneAsync(RemovalTimeout, () =>
                {
                    Cluster.Get(_first).Down(AddressOf(_second));
                    return Task.CompletedTask;
                });
                await _probe.FishForMessageAsync(m => m is Stopped, Timeout);

                // now the first node is the oldest again, but the third one may still have the singleton
                TellBuffer(_first, Removed(oldest));
                await peer.ExpectMsgAsync<HandOverToMe>(Timeout);
                await _probe.ExpectNoMsgAsync(TimeSpan.FromMilliseconds(500));
                peer.Reply(HandOverDone.Instance);
                await ExpectAsync(new Started(AddressOf(_first)));
            }
            finally
            {
                await ShutdownAsync(third);
            }
        }

        /// <summary>
        /// Creates a node where the test plays the singleton manager.
        /// </summary>
        private (ActorSystem System, TestProbe Peer) CreateThird()
        {
            var third = ActorSystem.Create(Sys.Name, Sys.Settings.Config);
            InitializeLogger(third);
            var peer = CreateTestProbe();
            var peerRef = peer.Ref;
            third.ActorOf(Props.Create(() => new Forwarder(peerRef)), "echo");
            return (third, peer);
        }

        /// <summary>
        /// The nodes join one after the other, so the first in the list is the oldest.
        /// </summary>
        private async Task FormClusterAsync(params ActorSystem[] systems)
        {
            foreach (var sys in systems)
            {
                var hasManager = sys == _first || sys == _second;
                var probe = _probe.Ref;
                var manager = hasManager
                    ? sys.ActorOf(ClusterSingletonManager.Props(
                        Props.Create(() => new SlowStoppingSingleton(probe)),
                        Stop.Instance,
                        ClusterSingletonManagerSettings.Create(sys).WithRemovalMargin(TimeSpan.FromSeconds(3))), "echo")
                    : ActorRefs.Nobody;

                Cluster.Get(sys).Join(AddressOf(systems[0]));
                await AwaitAssertAsync(() => SelfMember(sys).Status.Should().Be(MemberStatus.Up), TimeSpan.FromSeconds(20));
                if (hasManager)
                    await AwaitStartedAsync(sys, manager);
            }

            await AwaitAssertAsync(() =>
            {
                foreach (var sys in systems)
                    Cluster.Get(sys).State.Members.Count(m => m.Status == MemberStatus.Up).Should().Be(systems.Length);
            }, TimeSpan.FromSeconds(20));
        }

        /// <summary>
        /// Before the manager leaves Start, the initial cluster state would replace the members that the test sends.
        /// </summary>
        private async Task AwaitStartedAsync(ActorSystem sys, IActorRef manager)
        {
            await AwaitAssertAsync(async () =>
            {
                var probe = CreateTestProbe(sys);
                manager.Tell(new FSMBase.SubscribeTransitionCallBack(probe.Ref));
                var current = await probe.ExpectMsgAsync<FSMBase.CurrentState<ClusterSingletonState>>(TimeSpan.FromSeconds(1));
                manager.Tell(new FSMBase.UnsubscribeTransitionCallBack(probe.Ref));
                current.State.Should().NotBe(ClusterSingletonState.Start);
            }, TimeSpan.FromSeconds(20));
        }

        // the first node thinks that it is the oldest, and the third one lets it start the singleton
        private async Task StartSingletonOnFirstAsync(TestProbe peer)
        {
            TellBuffer(_first, new ClusterEvent.MemberUp(SelfMember(_first).CopyUp(0)));
            await peer.ExpectMsgAsync<HandOverToMe>(Timeout);
            peer.Reply(HandOverDone.Instance);
            await ExpectAsync(new Started(AddressOf(_first)));
        }

        private void RequestHandOver(ActorSystem from, TestProbe replyTo) =>
            from.ActorSelection(new RootActorPath(AddressOf(_first)) / "user" / "echo").Tell(HandOverToMe.Instance, replyTo.Ref);

        private async Task ExpectAsync(object expected, TimeSpan? timeout = null)
        {
            (await _probe.ExpectMsgAsync<object>(timeout ?? Timeout)).Should().Be(expected);
        }

        // the OldestChangedBuffer is the first unnamed child of the singleton manager
        private static void TellBuffer(ActorSystem sys, ClusterEvent.IMemberEvent evt) =>
            sys.ActorSelection("/user/echo/$a").Tell(evt);

        private static ClusterEvent.MemberRemoved Removed(Member member) =>
            new(member.Copy(MemberStatus.Leaving).Copy(MemberStatus.Exiting).Copy(MemberStatus.Removed), MemberStatus.Exiting);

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
