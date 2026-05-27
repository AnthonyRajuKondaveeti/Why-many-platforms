/**
 * useInboxSocket — Socket.IO connection to /inbox namespace.
 *
 * - Connects with JWT in auth handshake
 * - Handles new_message events (prepend to messages list)
 * - Exponential backoff on disconnect (1s, 2s, 4s, 8s, max 30s)
 * - Sends last_seen_at on reconnect for missed message replay
 * - Never stores messages in localStorage (privacy requirement)
 */
import { useEffect, useRef, useState, useCallback } from 'react';
import { io, Socket } from 'socket.io-client';
import type { InboxMessage, ConnectionStatus } from '../features/inbox/inbox.types';

interface UseInboxSocketOptions {
  token: string;
  wsUrl: string;
  onNewMessage: (msg: InboxMessage) => void;
}

export function useInboxSocket({ token, wsUrl, onNewMessage }: UseInboxSocketOptions) {
  const [connectionStatus, setConnectionStatus] = useState<ConnectionStatus>('disconnected');
  const socketRef = useRef<Socket | null>(null);
  const lastSeenAtRef = useRef<string>(new Date().toISOString());
  const backoffRef = useRef<number>(1000);

  // Stable ref to avoid re-creating the socket when onNewMessage identity changes
  const onNewMessageRef = useRef(onNewMessage);
  useEffect(() => {
    onNewMessageRef.current = onNewMessage;
  }, [onNewMessage]);

  useEffect(() => {
    const socket = io(`${wsUrl}/inbox`, {
      auth: { token },
      reconnection: false, // manual backoff below
    });

    socketRef.current = socket;

    socket.on('connect', () => {
      setConnectionStatus('connected');
      backoffRef.current = 1000; // reset backoff
      // Request missed messages since last seen
      socket.emit('reconnect_replay', { last_seen_at: lastSeenAtRef.current });
    });

    socket.on('new_message', (msg: InboxMessage) => {
      lastSeenAtRef.current = new Date().toISOString();
      onNewMessageRef.current(msg);
    });

    socket.on('disconnect', () => {
      setConnectionStatus('reconnecting');
      // Exponential backoff reconnect
      const delay = Math.min(backoffRef.current, 30000);
      backoffRef.current = delay * 2;
      setTimeout(() => {
        socket.connect();
      }, delay);
    });

    socket.on('connect_error', () => {
      setConnectionStatus('disconnected');
    });

    return () => {
      socket.disconnect();
    };
  }, [token, wsUrl]);

  return { connectionStatus };
}
