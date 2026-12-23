package cn.ussshenzhou.notenoughbandwidth.pipeline;

import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

import net.minecraft.network.NetworkManager;
import net.minecraft.network.Packet;

import com.google.common.collect.BiMap;

import cn.ussshenzhou.notenoughbandwidth.NebLog;
import cn.ussshenzhou.notenoughbandwidth.capture.DatasetRecorder;
import cn.ussshenzhou.notenoughbandwidth.codec.PacketCodec;
import cn.ussshenzhou.notenoughbandwidth.codec.PacketCodecType;
import cn.ussshenzhou.notenoughbandwidth.codec.zstd.BandwidthDictionary.Snapshot;
import cn.ussshenzhou.notenoughbandwidth.config.NebConfig;
import cn.ussshenzhou.notenoughbandwidth.session.NebSession;
import cn.ussshenzhou.notenoughbandwidth.session.NebSession.PeerReset;
import cn.ussshenzhou.notenoughbandwidth.stat.NebStats;
import cn.ussshenzhou.notenoughbandwidth.stat.PacketKindResolver;
import cn.ussshenzhou.notenoughbandwidth.util.ByteSize;
import cn.ussshenzhou.notenoughbandwidth.util.NebVarInt;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.util.concurrent.ScheduledFuture;

public class PacketAggregator extends ChannelDuplexHandler {

    private static final int INITIAL_CAPACITY = 8192;
    private static final int MIN_STATEFUL_BATCH_BYTES = 16;

    private static final long COLD_STREAM_BYTES = 32L * 1024L;

    private final NebSession session;
    private final PacketKindResolver resolver = new PacketKindResolver();
    private final ChannelIndex channelIndex = new ChannelIndex();
    private final CustomPayloadLookup payloadLookup = new CustomPayloadLookup();
    private final PacketBypassPolicy bypassPolicy = new PacketBypassPolicy(
        Arrays.asList(NebConfig.unaggregatedChannels),
        Arrays.asList(NebConfig.unaggregatedPacketTypes),
        payloadLookup);
    private final List<ChannelPromise> pending = new ArrayList<>();
    private final ReusableDirectBuffer spareAccumulator = new ReusableDirectBuffer();
    private final ReusableDirectBuffer spareIndexed = new ReusableDirectBuffer();
    private final ReusableDirectBuffer spareFrame = new ReusableDirectBuffer();

    private ByteBuf accumulator;
    private int packetCount;
    private boolean flushScheduled;
    private ScheduledFuture<?> flushFuture;
    private Runnable flushTask;
    private boolean removed;
    private boolean pendingContextReset;
    private long streamInputBytes;
    private boolean streamWarm;
    private long accumulatorStartedNanos;

    public PacketAggregator(NebSession session) {
        this.session = session;
    }

    @Override
    public void handlerAdded(ChannelHandlerContext ctx) {
        flushTask = () -> {
            flushScheduled = false;
            flushFuture = null;
            if (!removed && !deferSmallStatefulBatch(ctx)) {
                emit(ctx);
            }
        };
    }

    @Override
    public void write(ChannelHandlerContext ctx, Object message, ChannelPromise promise) {
        if (!(message instanceof ByteBuf body) || !session.outboundEnabled()) {
            if (accumulator != null) {
                emit(ctx);
            }
            if (message instanceof ByteBuf passed) {
                // Include bypassed frames in the stream totals.
                int size = passed.readableBytes() + NebVarInt.sizeOf(passed.readableBytes());
                record(size, size, 1);
                DatasetRecorder.global()
                    .record(true, PacketCodecType.STORED, size, 1, size, passed);
            }
            ctx.write(message, promise);
            return;
        }
        if (!body.isReadable()) {
            ctx.write(body, promise);
            return;
        }
        try {
            BiMap<Integer, Class<? extends Packet>> protocol = ctx.channel()
                .attr(NetworkManager.attrKeySendable)
                .get();
            bypassPolicy.refresh(protocol);
            int payloadId = payloadLookup.idOf(protocol);
            if (payloadId == CustomPayloadLookup.UNRESOLVED || bypassPolicy.shouldBypass(body, payloadId)) {
                emit(ctx);
                profile(ctx, body);
                int wireSize = body.readableBytes() + NebVarInt.sizeOf(body.readableBytes());
                DatasetRecorder.global()
                    .record(true, PacketCodecType.STORED, wireSize, 1, wireSize, body);
                ctx.write(body.retain(), promise);
                record(wireSize, wireSize, 1);
                ctx.flush();
                return;
            }
            profile(ctx, body);
            int bodySize = body.readableBytes();
            int entrySize = bodySize + NebVarInt.sizeOf(bodySize);
            int limit = Math.min(NebFrame.MAX_AGGREGATED_BYTES, NebConfig.maxExpandedFrameBytes);
            if (accumulator != null && entrySize > limit - accumulator.readableBytes()) {
                emit(ctx);
            }
            if (entrySize > limit) {
                // Preserve ordering while letting vanilla carry a large individual packet.
                record(entrySize, entrySize, 1);
                DatasetRecorder.global()
                    .record(true, PacketCodecType.STORED, entrySize, 1, entrySize, body);
                ctx.write(body.retain(), promise);
                return;
            }
            ByteBuf target = accumulator(ctx);
            NebVarInt.write(target, body.readableBytes());
            target.writeBytes(body);
            packetCount++;
            pending.add(promise);
        } finally {
            body.release();
        }
        if (accumulator != null && accumulator.readableBytes() >= NebConfig.flushThresholdBytes) {
            emit(ctx);
        } else {
            scheduleFlush(ctx);
        }
    }

    @Override
    public void flush(ChannelHandlerContext ctx) {
        if (accumulator == null || !accumulator.isReadable()) {
            ctx.flush();
            return;
        }
        scheduleFlush(ctx);
    }

    @Override
    public void close(ChannelHandlerContext ctx, ChannelPromise promise) {
        emit(ctx);
        ctx.close(promise);
    }

    @Override
    public void disconnect(ChannelHandlerContext ctx, ChannelPromise promise) {
        emit(ctx);
        ctx.disconnect(promise);
    }

    @Override
    public void handlerRemoved(ChannelHandlerContext ctx) {
        removed = true;
        cancelFlush();
        flushTask = null;
        releaseAccumulator();
        closeSpares();
        failPending(new ClosedChannelException());
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        removed = true;
        cancelFlush();
        releaseAccumulator();
        closeSpares();
        failPending(new ClosedChannelException());
        super.channelInactive(ctx);
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object event) throws Exception {
        if (event == PeerReset.INSTANCE) {
            cancelFlush();
            releaseAccumulator();
            channelIndex.clear();
            pendingContextReset = false;
            streamInputBytes = 0L;
            streamWarm = false;
            // Discard the old peer's writes locally. Minecraft treats cancellation as a connection failure.
            for (ChannelPromise promise : drainPending()) {
                promise.trySuccess();
            }
        }
        super.userEventTriggered(ctx, event);
    }

    private void scheduleFlush(ChannelHandlerContext ctx) {
        scheduleFlush(ctx, NebConfig.aggregationWindowMillis);
    }

    private void scheduleFlush(ChannelHandlerContext ctx, int delayMillis) {
        if (flushScheduled || flushTask == null) {
            return;
        }
        flushScheduled = true;
        if (delayMillis <= 0) {
            ctx.executor()
                .execute(flushTask);
        } else {
            flushFuture = ctx.executor()
                .schedule(flushTask, delayMillis, TimeUnit.MILLISECONDS);
        }
    }

    private boolean deferSmallStatefulBatch(ChannelHandlerContext ctx) {
        if (accumulator == null || !accumulator.isReadable()
            || !session.outboundEnabled()
            || !session.outboundType()
                .stateful()
            || accumulator.readableBytes() >= MIN_STATEFUL_BATCH_BYTES) {
            return false;
        }
        int baseWindow = NebConfig.aggregationWindowMillis;
        if (baseWindow <= 0 || accumulatorStartedNanos == 0L) {
            return false;
        }
        long maxDelayMillis = NebConfig.smallPacketCoalescingMillis;
        long elapsedNanos = System.nanoTime() - accumulatorStartedNanos;
        long maxDelayNanos = TimeUnit.MILLISECONDS.toNanos(maxDelayMillis);
        if (elapsedNanos >= maxDelayNanos) {
            return false;
        }
        long remainingMillis = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(maxDelayNanos - elapsedNanos));
        scheduleFlush(ctx, (int) Math.min(baseWindow, remainingMillis));
        return true;
    }

    private void cancelFlush() {
        if (flushFuture != null) {
            flushFuture.cancel(false);
            flushFuture = null;
        }
        flushScheduled = false;
    }

    private ByteBuf accumulator(ChannelHandlerContext ctx) {
        if (accumulator == null) {
            accumulator = spareAccumulator.take(ctx.alloc(), INITIAL_CAPACITY);
            packetCount = 0;
            accumulatorStartedNanos = System.nanoTime();
        }
        return accumulator;
    }

    private void emit(ChannelHandlerContext ctx) {
        cancelFlush();
        if (accumulator == null || !accumulator.isReadable()) {
            ctx.flush();
            return;
        }
        int rawSize = accumulator.readableBytes();
        int packets = packetCount;
        List<ChannelPromise> promises = drainPending();
        packetCount = 0;

        PacketCodecType type = session.outboundType();
        if (type == PacketCodecType.STORED || (!type.stateful() && rawSize < NebConfig.compressionThresholdBytes)) {
            emitPlain(ctx, promises, rawSize, packets);
            return;
        }

        ByteBuf frame;
        ByteBuf indexed = null;
        ByteBuf dictionaryUpdate = null;
        int indexMark = channelIndex.mark();
        try {
            indexed = indexChannels(ctx, accumulator);
            ByteBuf compressionPayload = indexed == null ? accumulator : indexed;
            Snapshot dictionary = session.nextOutboundDictionary();
            if (dictionary != null) {
                dictionaryUpdate = DictionaryFrame.encode(ctx.alloc(), dictionary);
                int wireSize = PluginMessageFrame.wireSize(dictionaryUpdate.readableBytes(), outboundPayloadId(ctx));
                session.installOutboundDictionary(dictionary);
                streamWarm = false;
                streamInputBytes = 0L;
                record(0, wireSize, 0);
                ChannelFuture dictionaryFuture = PluginMessageFrame
                    .write(ctx, dictionaryUpdate, outboundPayloadId(ctx));
                dictionaryUpdate.release();
                dictionaryUpdate = null;
                dictionaryFuture.addListener(ChannelFutureListener.CLOSE_ON_FAILURE);
            }
            frame = compressedFrame(ctx, type, compressionPayload, rawSize);
            if (frame != null) {
                session.observeOutbound(compressionPayload);
            }
        } catch (Throwable t) {
            release(dictionaryUpdate);
            channelIndex.rollback(indexMark);
            spareIndexed.give(indexed);
            releaseAccumulator();
            failPending(t);
            for (ChannelPromise promise : promises) {
                promise.tryFailure(t);
            }
            NebLog.error("Failed to build a frame for {}, closing the connection.", session.peerLabel(), t);
            ctx.close();
            return;
        }
        if (frame == null) {
            // The peer never saw the definitions this attempt would have introduced.
            channelIndex.rollback(indexMark);
            spareIndexed.give(indexed);
            emitPlain(ctx, promises, rawSize, packets);
            return;
        }

        int wireSize = PluginMessageFrame.wireSize(frame.readableBytes(), outboundPayloadId(ctx));
        DatasetRecorder.global()
            .record(true, type, wireSize, packets, rawSize, indexed == null ? accumulator : indexed);
        spareIndexed.give(indexed);
        releaseAccumulator();
        record(rawSize, wireSize, packets);

        ChannelFuture future;
        try {
            future = PluginMessageFrame.write(ctx, frame, outboundPayloadId(ctx));
        } catch (Throwable failure) {
            for (ChannelPromise promise : promises) {
                promise.tryFailure(failure);
            }
            NebLog.error("Failed to write a frame for {}, closing the connection.", session.peerLabel(), failure);
            ctx.close();
            return;
        } finally {
            frame.release();
        }
        future.addListener((ChannelFutureListener) completed -> {
            if (completed.isSuccess()) {
                for (ChannelPromise promise : promises) {
                    promise.trySuccess();
                }
            } else {
                for (ChannelPromise promise : promises) {
                    promise.tryFailure(completed.cause());
                }
            }
        });
        ctx.flush();
    }

    private void emitPlain(ChannelHandlerContext ctx, List<ChannelPromise> promises, int rawSize, int packets) {
        // The packets are written as slices, so they get a buffer of their own instead of the reused one.
        ByteBuf raw = ctx.alloc()
            .heapBuffer(rawSize, rawSize);
        raw.writeBytes(accumulator, accumulator.readerIndex(), rawSize);
        releaseAccumulator();
        try {
            int index = 0;
            while (raw.isReadable()) {
                int bodySize = NebVarInt.read(raw);
                ByteBuf body = raw.readSlice(bodySize)
                    .retain();
                DatasetRecorder.global()
                    .record(
                        true,
                        PacketCodecType.STORED,
                        bodySize + NebVarInt.sizeOf(bodySize),
                        1,
                        bodySize + NebVarInt.sizeOf(bodySize),
                        body);
                if (index < promises.size()) {
                    ctx.write(body, promises.get(index));
                } else {
                    ctx.write(body);
                }
                index++;
            }
        } catch (Throwable t) {
            failPending(t);
            for (ChannelPromise promise : promises) {
                promise.tryFailure(t);
            }
            NebLog.error("Failed to write buffered packets for {}, closing the connection.", session.peerLabel(), t);
            ctx.close();
            return;
        } finally {
            raw.release();
        }
        record(rawSize, rawSize, packets);
        ctx.flush();
    }

    private void record(int rawSize, int wireSize, int packets) {
        session.stats()
            .recordOutbound(rawSize, wireSize, packets);
        NebStats.traffic()
            .recordOutbound(rawSize, wireSize, packets);
        NebStats.timeline()
            .recordOutbound(rawSize, wireSize);
        if (NebConfig.debugLog) {
            NebLog.debug(
                "out {} packets, {} -> {} ({})",
                packets,
                ByteSize.format(rawSize),
                ByteSize.format(wireSize),
                ByteSize.formatRatio(rawSize, wireSize));
        }
    }

    private ByteBuf compressedFrame(ChannelHandlerContext ctx, PacketCodecType type, ByteBuf payload,
        int originalSize) {
        int rawSize = payload.readableBytes();
        PacketCodec codec = session.outboundCodec();
        int bound = codec.compressBound(rawSize);
        int headerSize = 1 + NebVarInt.sizeOf(rawSize);
        if (bound < 0 || bound > NebFrame.MAX_WIRE_BYTES - headerSize) {
            throw new IllegalStateException("NEB: codec bound exceeds Minecraft's frame length limit");
        }
        boolean resetContext = pendingContextReset;
        // The codec writes into a reused direct buffer. The frame handed on is a heap copy of the result.
        ByteBuf scratch = spareFrame.take(ctx.alloc(), headerSize + bound);
        ByteBuf frame = null;
        try {
            scratch.writeByte(NebFrame.header(type, resetContext));
            NebVarInt.write(scratch, rawSize);
            ByteBuffer source = payload.nioBuffer();
            ByteBuffer destination = scratch.nioBuffer(scratch.writerIndex(), bound);
            // Measure the bytes written from the view's initial position.
            int before = destination.position();
            codec.compress(source, destination);
            scratch.writerIndex(scratch.writerIndex() + (destination.position() - before));
            int frameSize = scratch.readableBytes();
            boolean expands = PluginMessageFrame.wireSize(frameSize, outboundPayloadId(ctx)) >= originalSize;
            if (!expands || (type.stateful() && streamWarm)) {
                frame = ctx.alloc()
                    .heapBuffer(frameSize, frameSize);
                frame.writeBytes(scratch);
            }
        } finally {
            spareFrame.give(scratch);
        }
        if (frame != null) {
            pendingContextReset = false;
            streamInputBytes = Math.min(Long.MAX_VALUE - rawSize, streamInputBytes) + rawSize;
            if (streamInputBytes >= COLD_STREAM_BYTES) {
                streamWarm = true;
            }
            return frame;
        }
        // Reset state after a stateful frame that did not compress.
        if (type.stateful()) {
            session.resetOutboundCodec();
            pendingContextReset = true;
            streamWarm = false;
            streamInputBytes = 0L;
        }
        return null;
    }

    /** Rewrites custom payload channel names in the buffered payload. */
    private ByteBuf indexChannels(ChannelHandlerContext ctx, ByteBuf payload) {
        int payloadId = payloadLookup.idOf(
            ctx.channel()
                .attr(NetworkManager.attrKeySendable)
                .get());
        if (payloadId == CustomPayloadLookup.UNRESOLVED || !carriesCustomPayload(payload, payloadId)) {
            return null;
        }
        ByteBuf result = spareIndexed.take(ctx.alloc(), payload.readableBytes() + 16);
        try {
            ByteBuf view = payload.duplicate();
            while (view.isReadable()) {
                int bodySize = NebVarInt.read(view);
                ByteBuf body = view.readSlice(bodySize);
                ByteBuf token = channelIndex.encode(ctx.alloc(), body, payloadId);
                if (token == null) {
                    NebVarInt.write(result, bodySize);
                    result.writeBytes(body, body.readerIndex(), bodySize);
                } else {
                    try {
                        NebVarInt.write(result, token.readableBytes());
                        result.writeBytes(token);
                    } finally {
                        token.release();
                    }
                }
            }
            return result;
        } catch (Throwable failure) {
            spareIndexed.give(result);
            throw failure;
        }
    }

    private static boolean carriesCustomPayload(ByteBuf payload, int payloadId) {
        NebVarInt.Cursor cursor = new NebVarInt.Cursor();
        int index = payload.readerIndex();
        int end = payload.writerIndex();
        while (index < end) {
            cursor.at(index);
            if (!NebVarInt.readAt(payload, cursor)) {
                return false;
            }
            int bodySize = cursor.value;
            int bodyStart = cursor.index;
            if (bodySize <= 0 || bodySize > end - bodyStart) {
                return false;
            }
            cursor.at(bodyStart);
            if (NebVarInt.readAt(payload, cursor) && cursor.value == payloadId) {
                return true;
            }
            index = bodyStart + bodySize;
        }
        return false;
    }

    private static void release(ByteBuf buffer) {
        if (buffer != null) {
            buffer.release();
        }
    }

    private int outboundPayloadId(ChannelHandlerContext ctx) {
        return payloadLookup.idOf(
            ctx.channel()
                .attr(NetworkManager.attrKeySendable)
                .get());
    }

    private void profile(ChannelHandlerContext ctx, ByteBuf body) {
        if (!NebConfig.collectPacketProfile) {
            return;
        }
        BiMap<Integer, Class<? extends Packet>> protocol = ctx.channel()
            .attr(NetworkManager.attrKeySendable)
            .get();
        NebStats.outboundProfile()
            .record(resolver.resolve(protocol, body), body.readableBytes() + NebVarInt.sizeOf(body.readableBytes()));
    }

    private void releaseAccumulator() {
        if (accumulator != null) {
            spareAccumulator.give(accumulator);
            accumulator = null;
        }
        packetCount = 0;
        accumulatorStartedNanos = 0L;
    }

    private void closeSpares() {
        spareAccumulator.close();
        spareIndexed.close();
        spareFrame.close();
    }

    private List<ChannelPromise> drainPending() {
        if (pending.isEmpty()) {
            return Collections.emptyList();
        }
        // Promise listeners can write to the channel synchronously.
        List<ChannelPromise> promises = new ArrayList<>(pending);
        pending.clear();
        return promises;
    }

    private void failPending(Throwable cause) {
        for (ChannelPromise promise : drainPending()) {
            promise.tryFailure(cause);
        }
    }
}
