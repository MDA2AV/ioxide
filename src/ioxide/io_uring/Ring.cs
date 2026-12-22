using System.Runtime.CompilerServices;
using static ioxide.Native;

// ReSharper disable SuggestVarOrType_BuiltInTypes
// ReSharper disable SuggestVarOrType_Elsewhere
#pragma warning disable CA1806

namespace ioxide;

public sealed unsafe class Ring : IDisposable
{
    private int _fd;

    /// <summary>
    /// The ring's descriptor until the ring is disposed, and 0 after: by then the number is closed, or holds
    /// something that is not this ring's to act on.
    /// </summary>
    public int Fd => _fd;

    private uint*       _sqHead;
    private uint*       _sqTail;
    private uint*       _sqArray;
    private uint        _sqMask;
    private uint*       _sqFlags;
    private uint        _sqEntries;
    private IoUringSqe* _sqes;

    private uint*       _cqHead;
    private uint*       _cqTail;
    private IoUringCqe* _cqes;
    private uint        _cqMask;

    private uint _sqeTail;

    private byte* _ringPtr;
    private nuint _ringSize;
    private nuint _sqeSize;

    private bool _hasSqArray;

    // What every enter is handed: the slot IORING_REGISTER_RING_FDS gave this ring, with
    // IORING_ENTER_REGISTERED_RING, so the kernel takes the file from the thread's table instead of an
    // fget/fput of the descriptor - or, with no slot, the descriptor and no flag.
    private int  _enterFd;
    private uint _enterFlags;

    internal int EnterFd => _enterFd;

    /// <summary>ENOMEM here is transient, so it is worth a few milliseconds before giving up.</summary>
    /// <remarks>
    /// A ring's memory is charged against RLIMIT_MEMLOCK and released ASYNCHRONOUSLY after close,
    /// so a host cycling reactors faster than the kernel reclaims them gets ENOMEM while nothing
    /// is leaking. Measured: 30,000 create-and-close rings failed 14,788 times, every failure
    /// clearing on a retry 5 ms later. Only ENOMEM is retried - every other errno is a decision
    /// the kernel has already made.
    ///
    /// This buys time against a reclaim backlog, not against a limit that is simply too small; for
    /// that, the message below names the ring's cost.
    /// </remarks>
    private static int SetupWithMemlockRetry(uint entries, IoUringParams* parameters)
    {
        // 5, 10, 20, 40, 80ms. Sized from the measured reclaim latency of a SINGLE ring - median
        // ~20ms, tail 47ms under load - not from a burst, where one ring is always coming back
        // within a few ms and a 30ms budget looked sufficient.
        const int attempts = 6;

        int fd = io_uring_setup(entries, parameters);

        for (int attempt = 0, delay = 5; fd == -ENOMEM && attempt < attempts - 1; attempt++, delay *= 2)
        {
            Thread.Sleep(delay);
            fd = io_uring_setup(entries, parameters);
        }

        return fd;
    }

    /// <summary>Roughly what one ring costs against RLIMIT_MEMLOCK, for the diagnostic above.</summary>
    private static int EstimateRingKib(uint entries)
        => (int)((entries * (64 + 4) + entries * 2 * 16 + 4096) / 1024);

    // A failed setup in terms a host can act on: a bare "errno 22" sends people to limits and
    // permissions first, when the usual cause is a kernel older than the setup flags (#270).
    internal static string DescribeSetupFailure(int errno, uint entries, string kernelRelease)
    {
        string failed = $"io_uring_setup failed with errno {errno} for a ring of {entries} entries on Linux {kernelRelease}";
        return errno switch
        {
            EINVAL when entries > 32768 => $"{failed}: the kernel allows at most 32768 (ServerConfig.RingEntries).",
            EINVAL when KernelOlderThan(kernelRelease, 6, 1)
                => $"{failed}: the kernel does not know SINGLE_ISSUER | DEFER_TASKRUN, and ioxide needs Linux 6.1 or later.",
            ENOMEM => $"{failed}: it costs roughly {EstimateRingKib(entries)} KiB of RLIMIT_MEMLOCK, and the kernel "
                      + "reclaims a closed ring's memory asynchronously - raise `ulimit -l`, lower "
                      + "ServerConfig.RingEntries, or create reactors less abruptly.",
            EPERM => $"{failed}: io_uring is disabled here, by the kernel.io_uring_disabled sysctl or by a seccomp "
                     + "profile such as a container runtime's default.",
            ENOSYS => $"{failed}: this kernel was built without io_uring.",
            _ => failed + ".",
        };
    }

    private static string KernelRelease()
    {
        try
        {
            return File.ReadAllText("/proc/sys/kernel/osrelease").Trim();
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            return Environment.OSVersion.Version.ToString();
        }
    }

    // "5.15.167.4-microsoft-standard-WSL2" is older than 6.1; "6.14.0-37-generic" is not.
    private static bool KernelOlderThan(string release, int major, int minor)
    {
        string[] parts = release.Split('.', '-');
        return parts.Length >= 2
               && int.TryParse(parts[0], out int a)
               && int.TryParse(parts[1], out int b)
               && (a < major || (a == major && b < minor));
    }

    public static Ring Create(uint entries)
    {
        // Prefer NO_SQARRAY (6.6+): the SQ slot index is implicit, dropping one
        // store + cache line per SQE. Fall back for older kernels (EINVAL).
        IoUringParams ioUringParams = default;
        ioUringParams.flags = IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN | IORING_SETUP_NO_SQARRAY;
        int fd = SetupWithMemlockRetry(entries, &ioUringParams);
        bool hasSqArray = false;

        if (fd == -EINVAL)
        {
            ioUringParams = default;
            ioUringParams.flags = IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN;
            fd = SetupWithMemlockRetry(entries, &ioUringParams);
            hasSqArray = true;
        }

        if (fd < 0)
        {
            throw new InvalidOperationException(DescribeSetupFailure(-fd, entries, KernelRelease()));
        }

        var ring = new Ring
        {
            _fd = fd,
            _sqEntries = ioUringParams.sq_entries,
            _hasSqArray = hasSqArray
        };

        nuint sqRingBytes = ioUringParams.sq_off.array + ioUringParams.sq_entries * sizeof(uint);
        nuint cqRingBytes = ioUringParams.cq_off.cqes  + ioUringParams.cq_entries * (nuint)sizeof(IoUringCqe);
        nuint ringBytes   = sqRingBytes > cqRingBytes ? sqRingBytes : cqRingBytes;

        void* ringMem = mmap(null, ringBytes, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_POPULATE, fd, IORING_OFF_SQ_RING);
        if (ringMem == (void*)-1)
        {
            close(fd);

            throw new InvalidOperationException("mmap(SQ_RING) failed");
        }
        ring._ringPtr  = (byte*)ringMem;
        ring._ringSize = ringBytes;

        nuint sqeBytes = ioUringParams.sq_entries * (nuint)sizeof(IoUringSqe);
        void* sqeMem = mmap(null, sqeBytes, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_POPULATE, fd, IORING_OFF_SQES);
        if (sqeMem == (void*)-1)
        {
            munmap(ringMem, ringBytes);
            close(fd);

            throw new InvalidOperationException("mmap(SQES) failed");
        }
        ring._sqes    = (IoUringSqe*)sqeMem;
        ring._sqeSize = sqeBytes;

        byte* ringPointer = (byte*)ringMem;
        ring._sqHead  = (uint*)(ringPointer + ioUringParams.sq_off.head);
        ring._sqTail  = (uint*)(ringPointer + ioUringParams.sq_off.tail);
        ring._sqArray = (uint*)(ringPointer + ioUringParams.sq_off.array);
        ring._sqMask  = *(uint*)(ringPointer + ioUringParams.sq_off.ring_mask);
        ring._sqFlags = (uint*)(ringPointer + ioUringParams.sq_off.flags);

        ring._cqHead = (uint*)(ringPointer + ioUringParams.cq_off.head);
        ring._cqTail = (uint*)(ringPointer + ioUringParams.cq_off.tail);
        ring._cqes   = (IoUringCqe*)(ringPointer + ioUringParams.cq_off.cqes);
        ring._cqMask = *(uint*)(ringPointer + ioUringParams.cq_off.ring_mask);

        ring.RegisterFd();

        return ring;
    }

    // The slot is in the calling thread's table, which is no restriction: only the thread that created a
    // SINGLE_ISSUER | DEFER_TASKRUN ring can enter it. A thread has 16 slots; without one, the descriptor.
    private void RegisterFd()
    {
        _enterFd = _fd;

        var update = new io_uring_rsrc_update { offset = uint.MaxValue, data = (ulong)_fd };
        if (io_uring_register(_fd, IORING_REGISTER_RING_FDS, &update, 1) == 1)
        {
            _enterFd    = (int)update.offset;
            _enterFlags = IORING_ENTER_REGISTERED_RING;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public IoUringSqe* GetSqe()
    {
        uint head = Volatile.Read(ref *_sqHead);

        if (_sqeTail - head >= _sqEntries)
        {
            return null;
        }

        uint slot = _sqeTail & _sqMask;
        if (_hasSqArray)
        {
            _sqArray[slot] = slot;
        }
        _sqeTail++;

        return &_sqes[slot];
    }

    public int SubmitAndWait(uint waitFor) => SubmitAndWait(waitFor, -1);

    /// <summary>
    /// As <see cref="SubmitAndWait(uint)"/>, with the wait bounded by <paramref name="timeoutMs"/>
    /// (negative: unbounded). A wait that runs out with nothing submitted returns -ETIME.
    /// </summary>
    public int SubmitAndWait(uint waitFor, long timeoutMs)
    {
        // liburing-style accounting: derive the submit count from the kernel-consumed head, so
        // SQEs published by an enter that consumed nothing (-EBUSY under CQ-overflow pressure)
        // are re-counted by the next call instead of stranding until later submits push them out.
        uint khead    = Volatile.Read(ref *_sqHead);
        uint toSubmit = _sqeTail - khead;

        if (_sqeTail != *_sqTail)
        {
            Volatile.Write(ref *_sqTail, _sqeTail);
        }

        if (toSubmit == 0 && waitFor == 0) return 0;

        uint flags = (waitFor > 0 ? IORING_ENTER_GETEVENTS : 0) | _enterFlags;

        if (timeoutMs < 0)
        {
            return io_uring_enter(_enterFd, toSubmit, waitFor, flags);
        }

        // The kernel copies both during the call, so the stack is fine.
        var ts  = new __kernel_timespec { tv_sec = timeoutMs / 1000, tv_nsec = timeoutMs % 1000 * 1_000_000 };
        var arg = new io_uring_getevents_arg { ts = (ulong)&ts };
        return io_uring_enter(_enterFd, toSubmit, waitFor, flags | IORING_ENTER_EXT_ARG, &arg, (nuint)sizeof(io_uring_getevents_arg));
    }

    // Batched CQ drain (liburing io_uring_for_each_cqe + io_uring_cq_advance):
    // read the kernel-written tail once (acquire), process the whole batch,
    // then publish the consumed head once (release) instead of once per CQE.

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public uint CqReady() => Volatile.Read(ref *_cqTail) - *_cqHead;

    /// <summary>Completions the CQ had no room for are held in the kernel until the next enter.</summary>
    internal bool CqOverflowed => (Volatile.Read(ref *_sqFlags) & IORING_SQ_CQ_OVERFLOW) != 0;

    /// <summary>Has the kernel move them into the CQ, submitting nothing and waiting for nothing. False if none came.</summary>
    internal bool FlushOverflow()
    {
        io_uring_enter(_enterFd, 0, 0, IORING_ENTER_GETEVENTS | _enterFlags);
        return CqReady() > 0;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ref readonly IoUringCqe CqeAt(uint i) => ref _cqes[(*_cqHead + i) & _cqMask];

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void CqAdvance(uint n) => Volatile.Write(ref *_cqHead, *_cqHead + n);

    /// <summary>Unmaps both rings and closes the descriptor, which frees the ring.</summary>
    public void Dispose()
    {
        UnmapAndUnregister();

        if (_fd > 0)
        {
            close(_fd); _fd = 0;
        }
    }

    /// <summary>
    /// Frees the ring as <see cref="Dispose"/> does, but leaves its number taken: /dev/null takes the ring's
    /// place there. For one case only - see Reactor.Teardown.
    /// </summary>
    internal void DisposeKeepingNumber()
    {
        UnmapAndUnregister();

        if (_fd > 0)
        {
            ReplaceWithDevNull(_fd);

            // No longer the ring's to close, even where the ring had to stay: a Dispose after this must not free the number.
            _fd = 0;
        }
    }

    // All that holds the ring but its descriptor.
    private void UnmapAndUnregister()
    {
        if (_ringPtr != null)
        {
            munmap(_ringPtr, _ringSize); _ringPtr = null;
        }

        if (_sqes != null)
        {
            munmap(_sqes,    _sqeSize);  _sqes    = null;
        }

        // Before the descriptor goes: the slot holds a reference to the ring, which would otherwise outlive
        // its close, memlock charge and all, until the thread exits. On the creating thread, like the rest
        // of the ring - another thread's slot of the same number is that thread's own ring.
        if (_enterFlags != 0)
        {
            var update = new io_uring_rsrc_update { offset = (uint)_enterFd };
            io_uring_register(_fd, IORING_UNREGISTER_RING_FDS, &update, 1);
            _enterFlags = 0;
        }
    }

    // With the mappings and the registered slot gone, the descriptor holds the ring's last reference, so replacing it
    // frees the ring just as a close would - but dup3 puts /dev/null at the number in the same step, so the number is
    // never free. Close-on-exec, as the ring's descriptor was, or every process the host starts would inherit it. With
    // no /dev/null to be had (a process out of descriptors) the ring stays open at its number, which keeps it taken too.
    private static void ReplaceWithDevNull(int fd)
    {
        int devNull = open("/dev/null", O_RDONLY | O_CLOEXEC, 0);
        if (devNull < 0)
        {
            return;
        }

        dup3(devNull, fd, O_CLOEXEC);
        close(devNull);
    }
}

#pragma warning restore CA1806
