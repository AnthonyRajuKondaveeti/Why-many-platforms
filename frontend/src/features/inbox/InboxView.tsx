/**
 * UnifiedInboxPage — real-time inbox with Socket.IO + virtualized list.
 *
 * Privacy: no messages in localStorage.
 * Performance: react-window virtualization for thousands of rows.
 */
import React, { useState, useCallback } from 'react';
import { FixedSizeList as List } from 'react-window';
import { useInbox } from '../../hooks/useInbox';
import type { InboxMessage, ConnectionStatus } from './inbox.types';

// ── ConnectionStatus indicator ────────────────────────────────────────────────
function ConnectionStatusBadge({ status }: { status: ConnectionStatus }) {
  const config: Record<ConnectionStatus, { dot: string; label: string }> = {
    connected:    { dot: 'bg-green-500',  label: 'Live' },
    reconnecting: { dot: 'bg-amber-400',  label: 'Reconnecting...' },
    disconnected: { dot: 'bg-red-500',    label: 'Offline' },
  };

  const { dot, label } = config[status];

  return (
    <div className="flex items-center gap-1.5 text-sm">
      <span className={`h-2 w-2 rounded-full ${dot}`} />
      <span>{label}</span>
      {status === 'disconnected' && (
        <div className="fixed top-0 left-0 right-0 bg-red-600 text-white text-center text-xs py-1 z-50">
          You are offline. Messages will appear when reconnected.
        </div>
      )}
    </div>
  );
}

// ── Platform icon/color ───────────────────────────────────────────────────────
const PLATFORM_CONFIG: Record<string, { label: string; color: string }> = {
  instagram: { label: 'IG',  color: 'bg-pink-500' },
  facebook:  { label: 'FB',  color: 'bg-blue-600' },
  linkedin:  { label: 'LI',  color: 'bg-blue-700' },
  x:         { label: 'X',   color: 'bg-black' },
  youtube:   { label: 'YT',  color: 'bg-red-600' },
  telegram:  { label: 'TG',  color: 'bg-sky-500' },
};

// ── MessageCard ───────────────────────────────────────────────────────────────
function MessageCard({
  message,
  onClick,
}: {
  message: InboxMessage;
  onClick: () => void;
}) {
  const platform = PLATFORM_CONFIG[message.platform] ?? { label: '?', color: 'bg-gray-400' };
  const preview = (message.body ?? '').slice(0, 120);
  const isUnread = message.status === 'unread';
  const absTime = new Date(message.created_at).toISOString();
  const diffMinutes = Math.round(
    (new Date(message.created_at).getTime() - Date.now()) / 60000
  );
  const relTime = new Intl.RelativeTimeFormat('en', { numeric: 'auto' }).format(
    diffMinutes,
    'minute'
  );

  return (
    <div
      role="button"
      tabIndex={0}
      onClick={onClick}
      onKeyDown={e => e.key === 'Enter' && onClick()}
      className={`flex gap-3 p-3 border-b cursor-pointer hover:bg-gray-50 ${isUnread ? 'bg-blue-50' : 'bg-white'}`}
    >
      <div
        className={`flex-none h-8 w-8 rounded-full ${platform.color} text-white text-xs flex items-center justify-center font-bold`}
      >
        {platform.label}
      </div>
      <div className="flex-1 min-w-0">
        <div className={`text-sm ${isUnread ? 'font-semibold' : 'font-normal'}`}>
          {message.sender_name ?? 'Unknown'}
        </div>
        <div className="text-xs text-gray-500 truncate">{preview}</div>
      </div>
      <div className="flex-none text-xs text-gray-400" title={absTime}>{relTime}</div>
    </div>
  );
}

// ── MessageDetailPanel ────────────────────────────────────────────────────────
function MessageDetailPanel({
  message,
  onClose,
}: {
  message: InboxMessage;
  onClose: () => void;
}) {
  return (
    <div className="fixed inset-y-0 right-0 w-96 bg-white shadow-xl flex flex-col z-40">
      <div className="flex justify-between items-center p-4 border-b">
        <h2 className="font-semibold">{message.sender_name ?? 'Unknown'}</h2>
        <button onClick={onClose} className="text-gray-500 hover:text-gray-700">✕</button>
      </div>
      <div className="flex-1 overflow-y-auto p-4">
        <p className="text-sm text-gray-800 whitespace-pre-wrap">{message.body}</p>
      </div>
      <div className="p-4 border-t">
        <input
          disabled
          placeholder="Reply coming soon (Phase 3B)"
          className="w-full border rounded px-3 py-2 text-sm bg-gray-50 text-gray-400 cursor-not-allowed"
        />
      </div>
    </div>
  );
}

// ── MessageFeed (virtualized) ─────────────────────────────────────────────────
function MessageFeed({
  messages,
  onSelect,
  selectedId,
}: {
  messages: InboxMessage[];
  onSelect: (msg: InboxMessage) => void;
  selectedId: string | null;
}) {
  return (
    <List
      height={600}
      itemCount={messages.length}
      itemSize={72}
      width="100%"
    >
      {({ index, style }) => (
        <div
          style={style}
          className={selectedId === messages[index].id ? 'ring-2 ring-inset ring-blue-400' : ''}
        >
          <MessageCard
            message={messages[index]}
            onClick={() => onSelect(messages[index])}
          />
        </div>
      )}
    </List>
  );
}

// ── UnifiedInboxPage ──────────────────────────────────────────────────────────
export default function InboxView() {
  // In a real app, token comes from auth context
  const token = (window as unknown as { __AUTH_TOKEN__?: string }).__AUTH_TOKEN__ ?? '';
  const wsUrl = (window as unknown as { __WS_URL__?: string }).__WS_URL__ ?? '';

  const [platformFilter, setPlatformFilter] = useState('');
  const [statusFilter, setStatusFilter] = useState('');
  const [selectedMessage, setSelectedMessage] = useState<InboxMessage | null>(null);

  const { messages, nextCursor, connectionStatus, markAsRead, loadMore, loading } = useInbox({
    token,
    wsUrl,
    platform: platformFilter || undefined,
    status: statusFilter || undefined,
  });

  const handleSelect = useCallback(async (msg: InboxMessage) => {
    setSelectedMessage(msg);
    if (msg.status === 'unread') {
      await markAsRead(msg.id);
    }
  }, [markAsRead]);

  return (
    <div className="flex flex-col h-full">
      {/* Header */}
      <div className="flex items-center justify-between px-4 py-3 border-b">
        <h1 className="text-lg font-semibold">Unified Inbox</h1>
        <ConnectionStatusBadge status={connectionStatus} />
      </div>

      {/* Filters */}
      <div className="flex gap-2 px-4 py-2 border-b bg-gray-50">
        <select
          value={platformFilter}
          onChange={e => setPlatformFilter(e.target.value)}
          className="text-sm border rounded px-2 py-1"
        >
          <option value="">All platforms</option>
          {Object.keys(PLATFORM_CONFIG).map(p => (
            <option key={p} value={p}>{PLATFORM_CONFIG[p].label}</option>
          ))}
        </select>
        <select
          value={statusFilter}
          onChange={e => setStatusFilter(e.target.value)}
          className="text-sm border rounded px-2 py-1"
        >
          <option value="">All statuses</option>
          <option value="unread">Unread</option>
          <option value="read">Read</option>
          <option value="snoozed">Snoozed</option>
        </select>
      </div>

      {/* Feed */}
      <div className="flex-1 overflow-hidden">
        {messages.length === 0 && !loading ? (
          <div className="flex items-center justify-center h-full text-gray-400 text-sm">
            No messages
          </div>
        ) : (
          <MessageFeed
            messages={messages}
            onSelect={handleSelect}
            selectedId={selectedMessage?.id ?? null}
          />
        )}
        {nextCursor && (
          <button
            onClick={loadMore}
            className="w-full py-2 text-sm text-blue-600 hover:underline"
          >
            Load more
          </button>
        )}
      </div>

      {/* Detail panel */}
      {selectedMessage && (
        <MessageDetailPanel
          message={selectedMessage}
          onClose={() => setSelectedMessage(null)}
        />
      )}
    </div>
  );
}
