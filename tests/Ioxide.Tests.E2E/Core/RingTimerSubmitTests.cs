using System.Runtime.InteropServices;
using ioxide;
using ioxide.timer;

namespace Ioxide.Tests;

/// <summary>
/// A ring submit can be refused (the reactor stopped, or its ring is gone). Nothing was
/// submitted, so the client's op source must be free for the next call instead of reporting an
/// operation still in flight.
/// </summary>
internal static class RingTimerSubmitTests
{
    public static void Register(Runner runner)
    {
        runner.Test("timer: a refused submit frees the timer for the next wait", () =>
        {
            var host = new RefusingHost { RefusalsLeft = 1 };
            var timer = new RingTimer(host);

            Assert.Throws<ObjectDisposedException>(() => timer.DelayNanosecondsAsync(123));
            int result = timer.DelayNanosecondsAsync(123).AsTask().GetAwaiter().GetResult();

            Assert.Equal(RingTimer.ETime, result);
            Assert.Equal("timeout,timeout", string.Join(",", host.Calls));
        });

        runner.Test("socket: a refused submit frees each socket operation for the next call", () =>
        {
            var host = new RefusingHost();
            using RingSocket socket = RingSocket.CreateTcp(host);
            byte[] buffer = new byte[16];
            GCHandle pin = GCHandle.Alloc(buffer, GCHandleType.Pinned);
            try
            {
                nint address = pin.AddrOfPinnedObject();

                host.RefusalsLeft = 1;
                Assert.Throws<ObjectDisposedException>(() => socket.ConnectAsync("127.0.0.1", 9));
                Assert.Equal(0, socket.ConnectAsync("127.0.0.1", 9).AsTask().GetAwaiter().GetResult());

                host.RefusalsLeft = 1;
                Assert.Throws<ObjectDisposedException>(() => socket.SendAsync(address, 4));
                Assert.Equal(4, socket.SendAsync(address, 4).AsTask().GetAwaiter().GetResult());

                host.RefusalsLeft = 1;
                Assert.Throws<ObjectDisposedException>(() => socket.RecvAsync(address, 4));
                Assert.Equal(4, socket.RecvAsync(address, 4).AsTask().GetAwaiter().GetResult());

                Assert.Equal("connect,connect,send,send,recv,recv", string.Join(",", host.Calls));
            }
            finally
            {
                pin.Free();
            }
        });
    }

    private sealed class RefusingHost : IRingHost
    {
        public int RefusalsLeft;
        public List<string> Calls { get; } = [];

        public bool OnReactorThread => true;

        public void ScheduleOnReactor(Action<object?> callback, object? state) => callback(state);

        public void SubmitConnect(int fd, nint sockaddr, int sockaddrLen, IRingCompletion completion)
            => Submit("connect", completion, 0);

        public void SubmitSend(int fd, nint buffer, int length, IRingCompletion completion)
            => Submit("send", completion, length);

        public void SubmitRecv(int fd, nint buffer, int length, IRingCompletion completion)
            => Submit("recv", completion, length);

        public void SubmitRead(int fd, nint buffer, int length, long offset, IRingCompletion completion)
            => Submit("read", completion, length);

        public void SubmitWrite(int fd, nint buffer, int length, long offset, IRingCompletion completion)
            => Submit("write", completion, length);

        public void SubmitTimeout(long nanoseconds, IRingCompletion completion)
            => Submit("timeout", completion, RingTimer.ETime);

        private void Submit(string call, IRingCompletion completion, int result)
        {
            Calls.Add(call);
            if (RefusalsLeft > 0)
            {
                RefusalsLeft--;
                throw new ObjectDisposedException(nameof(RefusingHost));
            }

            completion.Complete(result);
        }
    }
}
