/*
 * This file is part of packetevents - https://github.com/retrooper/packetevents
 * Copyright (C) 2022 retrooper and contributors
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

package io.github.retrooper.packetevents.manager.protocol;

import com.github.retrooper.packetevents.PacketEvents;
import com.github.retrooper.packetevents.manager.protocol.ProtocolManager;
import com.github.retrooper.packetevents.netty.channel.ChannelHelper;
import com.github.retrooper.packetevents.protocol.ProtocolVersion;
import com.github.retrooper.packetevents.protocol.player.ClientVersion;
import com.github.retrooper.packetevents.protocol.player.User;
import com.github.retrooper.packetevents.wrapper.PacketWrapper;
import io.github.retrooper.packetevents.util.protocolsupport.ProtocolSupportUtil;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.EventLoop;
import org.jspecify.annotations.Nullable;

import java.util.List;

public class ProtocolManagerImpl implements ProtocolManager {
    private static final boolean DEFER_LOCAL_TEST_PACKETS = Boolean.parseBoolean(
            System.getProperty("packetevents.spigot.deferTestPacketSerialization", "true"));

    private ProtocolVersion platformVersion;

    //TODO Implement
    private ProtocolVersion resolveVersionNoCache() {
        return ProtocolVersion.UNKNOWN;
    }

    @Override
    public ProtocolVersion getPlatformVersion() {
        if (platformVersion == null) {
            platformVersion = resolveVersionNoCache();
        }
        return platformVersion;
    }

    private static @Nullable EventLoop serializationLoop(Object channel) {
        if (!DEFER_LOCAL_TEST_PACKETS || !(channel instanceof Channel)) {
            return null;
        }
        Channel nettyChannel = (Channel) channel;
        if (!nettyChannel.isRegistered()) {
            return null;
        }
        EventLoop loop = nettyChannel.eventLoop();
        return loop.inEventLoop() ? null : loop;
    }

    // Local experiment: callers hand off wrappers and their payloads without mutating them.
    @Override
    public void sendPacket(Object channel, PacketWrapper<?> wrapper) {
        EventLoop loop = serializationLoop(channel);
        if (loop == null) {
            ProtocolManager.super.sendPacket(channel, wrapper);
        } else {
            loop.execute(() -> ProtocolManager.super.sendPacket(channel, wrapper));
        }
    }

    @Override
    public void sendPacketSilently(Object channel, PacketWrapper<?> wrapper) {
        EventLoop loop = serializationLoop(channel);
        if (loop == null) {
            ProtocolManager.super.sendPacketSilently(channel, wrapper);
        } else {
            loop.execute(() -> ProtocolManager.super.sendPacketSilently(channel, wrapper));
        }
    }

    @Override
    public void writePacket(Object channel, PacketWrapper<?> wrapper) {
        EventLoop loop = serializationLoop(channel);
        if (loop == null) {
            ProtocolManager.super.writePacket(channel, wrapper);
        } else {
            loop.execute(() -> ProtocolManager.super.writePacket(channel, wrapper));
        }
    }

    @Override
    public void writePacketSilently(Object channel, PacketWrapper<?> wrapper) {
        EventLoop loop = serializationLoop(channel);
        if (loop == null) {
            ProtocolManager.super.writePacketSilently(channel, wrapper);
        } else {
            loop.execute(() -> ProtocolManager.super.writePacketSilently(channel, wrapper));
        }
    }

    @Override
    public void sendPacket(Object channel, Object byteBuf) {
        if (ChannelHelper.isOpen(channel)) {
            //When ProtocolSupport is available, and we send a message through their logic handler,
            //we must retain the message.
            if (ProtocolSupportUtil.isAvailable() && byteBuf instanceof ByteBuf) {
                ((ByteBuf) byteBuf).retain();
            }
            ChannelHelper.writeAndFlush(channel, byteBuf);
        } else {
            ((ByteBuf) byteBuf).release();
        }
    }

    @Override
    public void sendPacketSilently(Object channel, Object byteBuf) {
        if (ChannelHelper.isOpen(channel)) {
            //Only call the encoders after ours in the pipeline.
            //Here we do not need to retain when ProtocolSupport is present
            ChannelHelper.writeAndFlushInContext(channel, PacketEvents.ENCODER_NAME, byteBuf);
        } else {
            ((ByteBuf) byteBuf).release();
        }
    }

    @Override
    public void writePacket(Object channel, Object byteBuf) {
        if (ChannelHelper.isOpen(channel)) {
            //Write to all encoders.
            //When ProtocolSupport is available, and we send a message through their logic handler,
            //we must retain the message.
            if (ProtocolSupportUtil.isAvailable() && byteBuf instanceof ByteBuf) {
                ((ByteBuf) byteBuf).retain();
            }
            ChannelHelper.write(channel, byteBuf);
        } else {
            ((ByteBuf) byteBuf).release();
        }
    }

    @Override
    public void writePacketSilently(Object channel, Object byteBuf) {
        if (ChannelHelper.isOpen(channel)) {
            //Only call the encoders after ours in the pipeline
            //Here we do not need to retain when ProtocolSupport is present
            ChannelHelper.writeInContext(channel, PacketEvents.ENCODER_NAME, byteBuf);
        } else {
            ((ByteBuf) byteBuf).release();
        }
    }

    @Override
    public void receivePacket(Object channel, Object byteBuf) {
        if (!((Channel) channel).eventLoop().inEventLoop()) {
            runReceiveInEventLoop(channel, byteBuf, () -> this.receivePacket0(channel, byteBuf));
            return;
        }
        this.receivePacket0(channel, byteBuf);
    }

    private void receivePacket0(Object channel, Object byteBuf) {
        if (ChannelHelper.isOpen(channel)) {
            List<String> handlerNames = ChannelHelper.pipelineHandlerNames(channel);
            //Account for ViaVersion
            if (handlerNames.contains("via-encoder")) {
                ChannelHelper.fireChannelReadInContext(channel, "via-decoder", byteBuf);
            }
            //Account for ProtocolSupport
            else if (handlerNames.contains("ps_decoder_transformer")) {
                //We want to skip ProtocolSupport's translation handlers,
                //because the buffer is fit for the current server-version
                ChannelHelper.fireChannelReadInContext(channel, "ps_decoder_transformer", byteBuf);
            } else if (handlerNames.contains("decompress")) {
                //We will have to just skip through the minecraft server's decompression handler
                ChannelHelper.fireChannelReadInContext(channel, "decompress", byteBuf);
            } else {
                if (handlerNames.contains("decrypt")) {
                    //We will have to just skip through the minecraft server's decryption handler
                    //We don't have to deal with decompressing, as that handler isn't currently in the pipeline
                    ChannelHelper.fireChannelReadInContext(channel, "decrypt", byteBuf);
                } else {
                    //No decompressing nor decrypting handlers are present
                    //You cannot fill this buffer up with chunks of packets,
                    //since we skip the packet-splitter handler.
                    ChannelHelper.fireChannelReadInContext(channel, "splitter", byteBuf);
                }
            }
        } else {
            ((ByteBuf) byteBuf).release();
        }
    }

    @Override
    public void receivePacketSilently(Object channel, Object byteBuf) {
        if (!((Channel) channel).eventLoop().inEventLoop()) {
            runReceiveInEventLoop(channel, byteBuf, () -> this.receivePacketSilently0(channel, byteBuf));
            return;
        }
        this.receivePacketSilently0(channel, byteBuf);
    }

    private void receivePacketSilently0(Object channel, Object byteBuf) {
        if (ChannelHelper.isOpen(channel)) {
            ChannelHelper.fireChannelReadInContext(channel, PacketEvents.DECODER_NAME, byteBuf);
        } else {
            ((ByteBuf) byteBuf).release();
        }
    }

    private static void runReceiveInEventLoop(Object channel, Object byteBuf, Runnable task) {
        try {
            ((Channel) channel).eventLoop().execute(task);
        } catch (Throwable t) {
            ((ByteBuf) byteBuf).release();
            throw t;
        }
    }

    @Override
    public ClientVersion getClientVersion(Object channel) {
        User user = getUser(channel);
        if (user.getClientVersion() == null) {
            return ClientVersion.UNKNOWN;
        }
        return user.getClientVersion();
    }
}
