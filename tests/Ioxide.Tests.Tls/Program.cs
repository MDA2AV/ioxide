namespace Ioxide.Tests;

/// <summary>
/// TLS termination. The default configuration is BoringSSL in both directions and needs no kernel
/// module, so most of the suite runs anywhere. The kTLS TX opt-in tests need the Linux 'tls'
/// module, which does not survive a reboot and does not autoload for an unprivileged process, so
/// it is loaded once per boot:
///
///     sudo modprobe tls
///
/// Those tests skip when the module is absent rather than reporting a failure.
/// </summary>
internal static class Program
{
    private static int Main()
    {
        var runner = new Runner();
        bool ktls = Sidecars.KtlsAvailable();
        Console.WriteLine($"kTLS {(ktls ? "available" : "absent - sudo modprobe tls")}\n");

        TlsTests.Register(runner, ktls);
        DecryptFaultTests.Register(runner, ktls);
        TlsPipeTests.Register(runner, ktls);
        OffReactorFlushTests.Register(runner, ktls);
        TlsAbortTests.Register(runner, ktls);
        MutualTlsTests.Register(runner, ktls);
        MutualTlsConfigTests.Register(runner);
        SniTests.Register(runner, ktls);
        SniConfigTests.Register(runner);
        RotationTests.Register(runner, ktls);
        RotationLifecycleTests.Register(runner);
        KeyAndPostureReportingTests.Register(runner);
        RotationValidatingClientTests.Register(runner);
        PostureTests.Register(runner);
        FormatTests.Register(runner);
        ReadTimeoutTests.Register(runner, ktls);

        // Areas reserved for the failing-test review pass; empty until one lands.
        IdentitySubjectTests.Register(runner);
        SessionResumptionTests.Register(runner);
        PrologueReaderTests.Register(runner);
        TruncationTests.Register(runner);
        PipeCompleteTests.Register(runner);
        KernelRxHandoffTests.Register(runner, ktls);
        KtlsControlRecordTests.Register(runner, ktls);
        KtlsRecvPauseTests.Register(runner, ktls);
        TlsIncrementalTests.Register(runner);
        WriterContractTests.Register(runner);
        SessionLifetimeTests.Register(runner);
        SessionEndTests.Register(runner, ktls);
        TlsPipeValidityTests.Register(runner);
        AnchorSourceTests.Register(runner);
        RotationIntegrityTests.Register(runner);
        AlpnNegotiationTests.Register(runner);
        ContextBuildTests.Register(runner);
        ReactorStopTests.Register(runner);
        DualStackTlsTests.Register(runner, ktls);
        TlsLetGoBufferTests.Register(runner, ktls);
        TlsMoveTests.Register(runner, ktls);
        TlsMoveKtlsTests.Register(runner, ktls);

        // The kTLS handoff at its edges: a peer whose FIN came in with its Finished, and where the handshake deadline
        // ends and the receive handoff's own bound begins.
        KtlsHandoffEdgeTests.Register(runner, ktls);

        // A file sent with splice, where the kernel makes the records.
        FileSendKtlsTests.Register(runner, ktls);

        return runner.Summary();
    }
}
