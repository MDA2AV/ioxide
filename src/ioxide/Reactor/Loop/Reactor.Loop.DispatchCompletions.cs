using static ioxide.Native;

namespace ioxide;

// Loop - Dispatch Completions
public sealed unsafe partial class Reactor
{

#region Send

    // Shared by both dispatchers. Handles plain SEND (one CQE) and SEND_ZC (a data CQE carrying
    // IORING_CQE_F_MORE, then a separate IORING_CQE_F_NOTIF once the kernel releases the slab).
    private void OnSendCompletion(int slot, ushort gen, int res, uint cqeFlags)
    {
        TcpConnection? conn = ConnAt(slot, gen);
        if (conn == null)
        {
            return;   // stale CQE - never touch the slot's new tenant
        }

        // Zero-copy buffer-release notification: the kernel is done with the slab. Recycle once the
        // data is fully sent and no further notifs are outstanding.
        if ((cqeFlags & IORING_CQE_F_NOTIF) != 0)
        {
            if (--conn.ZcNotifPending == 0 && conn.WriteHead >= conn.WriteInFlight)
            {
                FinishSend(conn);
            }
            return;
        }

        if (res <= 0)
        {
            // Failed: nothing more goes out. A zero-copy send still posts its notif, so the
            // teardown runs from FinishSend once the kernel has let go of the slab.
            SubmitCancel(Tag(KindTcpRecv, gen, conn.Slot));   // the multishot recv is still armed
            conn.CloseAfterSend = true;
            conn.SuppressWriteShutdown();
            conn.MarkClosed();
            conn.WriteInFlight = conn.WriteHead;
            res = 0;
        }
        conn.WriteHead += res;

        // A zero-copy send posts its data CQE with F_MORE and a notif will follow; hold the slab until
        // that notif arrives. Plain SEND never sets F_MORE, so this is a no-op for it.
        if ((cqeFlags & IORING_CQE_F_MORE) != 0)
        {
            conn.ZcNotifPending++;
        }

        if (conn.WriteHead < conn.WriteInFlight)
        {
            // Partial send: rare with MSG_WAITALL, except in a flush spilled past UIO_MAXIOV iovecs, where every SENDMSG
            // but the last is one (BuildIovec). Resubmit the remainder.
            if (conn.FlushVectored)
            {
                conn.AdvanceIov(res);   // trim the iovec past the bytes just sent
                SubmitSendMsg(conn, gen);
            }
            else
            {
                SubmitSend(conn, gen, conn.WriteBuffer + conn.WriteHead, (uint)(conn.WriteInFlight - conn.WriteHead), conn.SendOpFlags);
            }
            return;
        }

        // Data fully sent: a ZC send still waits for its outstanding notif(s).
        if (conn.ZcNotifPending == 0)
        {
            FinishSend(conn);
        }
    }

    // The kernel is done with the slab, or a file send with the socket: complete the flush, then any teardown that waited
    // for it.
    internal void FinishSend(TcpConnection conn)
    {
        // Before whoever waits for this flush is told, as it may well send on: the connection's next reactor tells it.
        if (conn.MoveState == TcpConnection.MoveWaiting && conn.IdleButForTheSend && HandOver(conn, flushDone: true))
        {
            return;
        }

        conn.CompleteFlush();

        if (conn.CloseAfterSend && !conn.CloseNotifyInFlight)   // or the close_notify's completion lets go (CloseNotifyOver)
        {
            LetGoAfterSend(conn);
        }
    }

    // The teardown a send in the kernel held back (CloseFromRecv): out of the table, and the reactor's ref released.
    private void LetGoAfterSend(TcpConnection conn)
    {
        EndMove(conn);
        if (_recvStarved.Count > 0)
        {
            // A recv parked has no completion to end it, and left in the line its name could be answered by a later
            // connection in the slot whose 16-bit tag is the same, whose recv would then be armed twice.
            _recvStarved.Remove(NameOf(conn));
        }
        Untrack(conn);
        conn.ReleaseReactorRef();
    }

#endregion

#region Wake

    private void OnWakeCompletion(bool more)
    {
        // Drain the eventfd counter so the next write re-triggers POLLIN; queues
        // drain at the top of the next loop iteration.
        ulong drain;
        read(_wakeFd, &drain, 8);
        if (!more)
        {
            ArmWakePoll();
        }
    }

#endregion

#region Client

    private void OnClientCompletion(int slot, int result)
    {
        IRingCompletion? target = _opTargets[slot];
        _opTargets[slot] = null;
        _opFree[_opFreeTop++] = slot;

        // The slot is free before Complete - the inline continuation may submit its next op.
        if (target != null)
        {
            CompleteClientOp(target, result);
        }
    }

#endregion

}
