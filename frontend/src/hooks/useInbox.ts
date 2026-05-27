/**
 * useInbox — fetches inbox messages, handles pagination, integrates socket events.
 */
import { useState, useCallback, useEffect } from 'react';
import axios from 'axios';
import type { InboxMessage, InboxListResponse, ConnectionStatus } from '../features/inbox/inbox.types';
import { useInboxSocket } from './useInboxSocket';

interface UseInboxOptions {
  token: string;
  wsUrl?: string;
  platform?: string;
  status?: string;
}

interface UseInboxReturn {
  messages: InboxMessage[];
  nextCursor: string | null;
  loading: boolean;
  connectionStatus: ConnectionStatus;
  markAsRead: (id: string) => Promise<void>;
  loadMore: () => void;
}

export function useInbox({ token, wsUrl = '', platform, status }: UseInboxOptions): UseInboxReturn {
  const [messages, setMessages] = useState<InboxMessage[]>([]);
  const [nextCursor, setNextCursor] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);

  const fetchMessages = useCallback(async (cursor?: string) => {
    setLoading(true);
    try {
      const params: Record<string, string> = {};
      if (platform) params.platform = platform;
      if (status) params.status = status;
      if (cursor) params.before = cursor;

      const res = await axios.get<InboxListResponse>('/api/v1/social/inbox', {
        headers: { Authorization: `Bearer ${token}` },
        params,
      });
      setMessages(prev => cursor ? [...prev, ...res.data.messages] : res.data.messages);
      setNextCursor(res.data.next_cursor);
    } finally {
      setLoading(false);
    }
  }, [token, platform, status]);

  useEffect(() => { void fetchMessages(); }, [fetchMessages]);

  // Prepend new socket message at top
  const handleNewMessage = useCallback((msg: InboxMessage) => {
    setMessages(prev => [msg, ...prev]);
  }, []);

  const { connectionStatus } = useInboxSocket({
    token,
    wsUrl,
    onNewMessage: handleNewMessage,
  });

  const markAsRead = useCallback(async (id: string) => {
    // Optimistic update
    setMessages(prev =>
      prev.map(m => m.id === id ? { ...m, status: 'read' as const } : m)
    );
    try {
      await axios.patch(
        `/api/v1/social/inbox/${id}/status`,
        { status: 'read' },
        { headers: { Authorization: `Bearer ${token}` } }
      );
    } catch {
      // Revert on failure
      setMessages(prev =>
        prev.map(m => m.id === id ? { ...m, status: 'unread' as const } : m)
      );
    }
  }, [token]);

  const loadMore = useCallback(() => {
    if (nextCursor) {
      void fetchMessages(nextCursor);
    }
  }, [fetchMessages, nextCursor]);

  return {
    messages,
    nextCursor,
    loading,
    connectionStatus,
    markAsRead,
    loadMore,
  };
}
