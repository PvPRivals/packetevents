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

package com.github.retrooper.packetevents.event.simple;

import com.github.retrooper.packetevents.protocol.ConnectionState;
import com.github.retrooper.packetevents.protocol.player.User;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.UnknownNullability;

import java.util.ArrayDeque;

@ApiStatus.Internal
public final class PlayEventPool {

    public static final boolean ENABLED = Boolean.parseBoolean(
            System.getProperty("packetevents.spigot.poolPlayEvents", "true"));

    private static final int MAX_IDLE_PER_DIRECTION = 16;
    private static final ThreadLocal<PlayEventPool> LOCAL = new ThreadLocal<>();

    private final ArrayDeque<PacketPlaySendEvent> idleSends = new ArrayDeque<>();
    private final ArrayDeque<PacketPlayReceiveEvent> idleReceives = new ArrayDeque<>();
    private final ArrayDeque<PacketPlaySendEvent> activeSends = new ArrayDeque<>();
    private final ArrayDeque<PacketPlayReceiveEvent> activeReceives = new ArrayDeque<>();
    private int depth;

    private PlayEventPool() {
    }

    public static PlayEventPool enter() {
        PlayEventPool pool = LOCAL.get();
        if (pool == null) {
            pool = new PlayEventPool();
            LOCAL.set(pool);
        }
        pool.depth++;
        return pool;
    }

    public void exit() {
        // Keep outer events borrowed while nested packet processing is in progress.
        if (--this.depth != 0) {
            return;
        }

        PacketPlaySendEvent send;
        while ((send = this.activeSends.pollLast()) != null) {
            // A write promise can still hold this event after the handler returns.
            if (send.hasTasksAfterSend()) {
                continue;
            }
            send.recycle();
            if (this.idleSends.size() < MAX_IDLE_PER_DIRECTION) {
                this.idleSends.addLast(send);
            }
        }

        PacketPlayReceiveEvent receive;
        while ((receive = this.activeReceives.pollLast()) != null) {
            receive.recycle();
            if (this.idleReceives.size() < MAX_IDLE_PER_DIRECTION) {
                this.idleReceives.addLast(receive);
            }
        }
    }

    public static PacketPlaySendEvent send(
            Object channel, User user, @UnknownNullability Object player, Object buffer, boolean translating
    ) {
        PlayEventPool pool = ENABLED ? LOCAL.get() : null;
        if (pool == null || pool.depth == 0) {
            return new PacketPlaySendEvent(channel, user, player, buffer, translating, ConnectionState.PLAY);
        }

        PacketPlaySendEvent event = pool.idleSends.pollLast();
        if (event == null) {
            event = new PacketPlaySendEvent(channel, user, player, buffer, translating, ConnectionState.PLAY);
            pool.activeSends.addLast(event);
        } else {
            pool.activeSends.addLast(event);
            event.reuse(channel, user, player, buffer, translating);
        }
        return event;
    }

    public static PacketPlayReceiveEvent receive(
            Object channel, User user, @UnknownNullability Object player, Object buffer, boolean translating
    ) {
        PlayEventPool pool = ENABLED ? LOCAL.get() : null;
        if (pool == null || pool.depth == 0) {
            return new PacketPlayReceiveEvent(channel, user, player, buffer, translating, ConnectionState.PLAY);
        }

        PacketPlayReceiveEvent event = pool.idleReceives.pollLast();
        if (event == null) {
            event = new PacketPlayReceiveEvent(channel, user, player, buffer, translating, ConnectionState.PLAY);
            pool.activeReceives.addLast(event);
        } else {
            pool.activeReceives.addLast(event);
            event.reuse(channel, user, player, buffer, translating);
        }
        return event;
    }
}
