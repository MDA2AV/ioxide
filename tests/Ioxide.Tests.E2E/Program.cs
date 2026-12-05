namespace Ioxide.Tests;

/// <summary>
/// The engine suite: reactor lifecycle, the TCP read and write paths, hardening against malformed
/// or hostile peers, UDP, the QUIC transport and its ngtcp2 engine, and the two HTTP/3 layers.
/// Everything here runs against real servers over real sockets and needs no external dependency.
/// </summary>
internal static class Program
{
    private static int Main()
    {
        var runner = new Runner();

        CoreTests.Register(runner);
        ListenerReleaseTests.Register(runner);
        ListenerAddressTests.Register(runner);
        TimerTests.Register(runner);
        AffinityTests.Register(runner);
        KestrelTests.Register(runner);
        HardeningTests.Register(runner);
        IncrementalTests.Register(runner);
        RecvBufferReclaimTests.Register(runner);
        ConnectionAbortTests.Register(runner);
        GracefulAbortTests.Register(runner);
        IncrementalDryRingTests.Register(runner);
        LetGoBufferTests.Register(runner);
        StarvedRecvTests.Register(runner);
        StarvedRecvEdgeTests.Register(runner);
        LetGoHandlerStyleTests.Register(runner);
        KestrelLetGoTests.Register(runner);
        KestrelMoveTests.Register(runner);
        SendInFlightRecycleTests.Register(runner);
        TcpSweepTests.Register(runner);
        SlotTests.Register(runner);
        PooledReturnTests.Register(runner);
        HandlerRefTests.Register(runner);
        MoveTests.Register(runner);
        MoveHostTests.Register(runner);
        MoveEndTests.Register(runner);
        MoveStopTests.Register(runner);
        MoveStreamTests.Register(runner);
        MoveFlushTests.Register(runner);
        MoveFlushStormTests.Register(runner);
        MoveSendTests.Register(runner);
        MovePickupTests.Register(runner);
        RebalanceTests.Register(runner);
        MoveClientTests.Register(runner);
        PipeReaderContractTests.Register(runner);
        WriteContractTests.Register(runner);
        AdapterEndTests.Register(runner);
        SegmentedIovLimitTests.Register(runner);
        PipeValidityTests.Register(runner);
        TcpTimeoutTests.Register(runner);
        AcceptExhaustionTests.Register(runner);
        ExecInheritanceTests.Register(runner);
        ReactorSetupTeardownTests.Register(runner);
        PostTests.Register(runner);
        GcTests.Register(runner);
        RingTimerTests.Register(runner);
        StopParkedTests.Register(runner);
        StopDrainTests.Register(runner);
        ReactorStartTests.Register(runner);
        ReactorLoopTests.Register(runner);
        UdpTests.Register(runner);
        QuicTests.Register(runner);
        QuicEngineTests.Register(runner);
        H3Tests.Register(runner);
        QuicMutualTlsTests.Register(runner);
        QuicPeerCertificateTests.Register(runner);
        QuicSniTests.Register(runner);
        QuicRotationTests.Register(runner);
        Http3Tests.Register(runner);

        // Areas reserved for the failing-test review pass; empty until one lands.
        QuicIdentityCapTests.Register(runner);
        QuicTeardownWireTests.Register(runner);
        QuicErrorCodeTests.Register(runner);
        QuicReadTimeoutTests.Register(runner);
        QuicUnansweredStreamTests.Register(runner);
        QuicDeferredFaultTests.Register(runner);
        QuicStreamAllowanceTests.Register(runner);
        QuicSendStreamTests.Register(runner);
        QuicTimerTests.Register(runner);
        QuicSniHostileTests.Register(runner);
        QuicTransportParameterTests.Register(runner);
        QuicDemuxRoutingTests.Register(runner);
        QuicMigrationTests.Register(runner);
        QuicFleetJoinTests.Register(runner);
        QuicClientCertTimingTests.Register(runner);
        H3BodyTruncationTests.Register(runner);
        H3StopSendingTests.Register(runner);
        H3HeldChunkTests.Register(runner);
        H3ErrorCodeTests.Register(runner);
        Nghttp3ManyFieldsTests.Register(runner);
        H3CriticalStreamTests.Register(runner);
        H3AlpnTests.Register(runner);
        Http2BodyTests.Register(runner);
        MoveHttp2Tests.Register(runner);
        MoveWrappedHttp2Tests.Register(runner);
        MoveWrappedTlsHttp2Tests.Register(runner);
        MoveHttp2OverPipesTests.Register(runner);
        MoveHttp2GivenHostTests.Register(runner);
        Http2StreamedFaultTests.Register(runner);
        Http2BufferedFaultTests.Register(runner);
        Http2PeerGoAwayWireTests.Register(runner);
        StreamedPeerGoneTests.Register(runner);
        EarlyAnswerTests.Register(runner);
        Http3EarlyAnswerTests.Register(runner);
        QuicStreamingCreditTests.Register(runner);
        Http3BodyTests.Register(runner);
        Http3RequestReuseTests.Register(runner);
        H3BodyModeTests.Register(runner);
        H3BufferedFaultTests.Register(runner);
        H3NullAnswerTests.Register(runner);
        StreamResetTests.Register(runner);
        HandlerFaultHookTests.Register(runner);
        H3BodyLimitTests.Register(runner);
        H3LargeResponseTests.Register(runner);
        OffReactorStreamTests.Register(runner);
        OffReactorH2FixTests.Register(runner);
        OffReactorH2EarlyFlushTests.Register(runner);
        OffReactorH3FixTests.Register(runner);
        KestrelTlsTests.Register(runner);
        KestrelListenAddressTests.Register(runner);
        KestrelBindFailureTests.Register(runner);
        KestrelAddressParityTests.Register(runner);
        KestrelBadRecordTests.Register(runner);
        KestrelReactorStopTests.Register(runner);

        return runner.Summary();
    }
}
