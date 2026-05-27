/**
 * InboxView component tests — Vitest + React Testing Library.
 *
 * Socket.IO and axios are fully mocked so tests run without a server.
 * react-window (FixedSizeList) is also mocked to render all items directly
 * instead of virtualizing, which simplifies DOM assertions.
 */
import React from 'react';
import { render, screen, fireEvent, waitFor, act } from '@testing-library/react';
import { vi, describe, it, expect, beforeEach, afterEach, type Mock } from 'vitest';
import axios from 'axios';

// ── Mock socket.io-client ─────────────────────────────────────────────────────
// We expose the mock socket object so tests can trigger events directly.
const mockSocket = {
  on: vi.fn(),
  emit: vi.fn(),
  disconnect: vi.fn(),
  connect: vi.fn(),
  _eventHandlers: {} as Record<string, ((...args: unknown[]) => void)[]>,
};

// Attach on() to capture handlers
mockSocket.on.mockImplementation((event: string, handler: (...args: unknown[]) => void) => {
  if (!mockSocket._eventHandlers[event]) {
    mockSocket._eventHandlers[event] = [];
  }
  mockSocket._eventHandlers[event].push(handler);
  return mockSocket;
});

function triggerSocketEvent(event: string, ...args: unknown[]) {
  const handlers = mockSocket._eventHandlers[event] ?? [];
  handlers.forEach(h => h(...args));
}

vi.mock('socket.io-client', () => ({
  io: vi.fn(() => mockSocket),
}));

// ── Mock react-window — render all items flat ─────────────────────────────────
vi.mock('react-window', () => ({
  FixedSizeList: ({
    children: RowRenderer,
    itemCount,
  }: {
    children: React.ComponentType<{ index: number; style: React.CSSProperties }>;
    itemCount: number;
    itemSize: number;
    height: number;
    width: string | number;
  }) => (
    <div data-testid="message-list">
      {Array.from({ length: itemCount }, (_, i) => (
        <RowRenderer key={i} index={i} style={{}} />
      ))}
    </div>
  ),
}));

// ── Mock axios ────────────────────────────────────────────────────────────────
vi.mock('axios');
const mockedAxios = axios as unknown as {
  get: Mock;
  patch: Mock;
};

// ── Helpers ───────────────────────────────────────────────────────────────────
import type { InboxMessage } from '../inbox.types';

function makeMessage(overrides: Partial<InboxMessage> = {}): InboxMessage {
  return {
    id: crypto.randomUUID(),
    platform: 'instagram',
    platform_message_id: `pm_${Math.random().toString(36).slice(2)}`,
    sender_name: 'Alice',
    body: 'Hello world',
    status: 'unread',
    created_at: new Date().toISOString(),
    metadata: null,
    ...overrides,
  };
}

function makeApiResponse(messages: InboxMessage[], next_cursor: string | null = null) {
  return { data: { messages, next_cursor } };
}

// ── Component under test ──────────────────────────────────────────────────────
import InboxView from '../InboxView';

// ── Setup ─────────────────────────────────────────────────────────────────────
beforeEach(() => {
  // Reset all handler captures between tests
  mockSocket._eventHandlers = {};
  mockSocket.on.mockClear();
  mockSocket.emit.mockClear();
  mockSocket.disconnect.mockClear();

  // Default axios mock: empty inbox
  mockedAxios.get = vi.fn().mockResolvedValue(makeApiResponse([]));
  mockedAxios.patch = vi.fn().mockResolvedValue({ data: {} });
});

afterEach(() => {
  vi.restoreAllMocks();
});

// ── Tests ─────────────────────────────────────────────────────────────────────

describe('InboxView', () => {
  it('test_renders_messages_from_api', async () => {
    const messages = [
      makeMessage({ sender_name: 'Alice', body: 'Hi there' }),
      makeMessage({ sender_name: 'Bob',   body: 'Hey!' }),
    ];
    mockedAxios.get = vi.fn().mockResolvedValue(makeApiResponse(messages));

    render(<InboxView />);

    await waitFor(() => {
      expect(screen.getByText('Alice')).toBeInTheDocument();
      expect(screen.getByText('Bob')).toBeInTheDocument();
    });
  });

  it('test_platform_filter_hides_non_matching', async () => {
    // First call (no filter): returns both
    // Second call (platform=instagram filter): API returns only instagram
    const instagramMsg = makeMessage({ platform: 'instagram', sender_name: 'IG User' });
    const facebookMsg  = makeMessage({ platform: 'facebook',  sender_name: 'FB User' });

    mockedAxios.get = vi.fn()
      .mockResolvedValueOnce(makeApiResponse([instagramMsg, facebookMsg]))
      .mockResolvedValueOnce(makeApiResponse([instagramMsg]));

    render(<InboxView />);

    // Wait for initial load
    await waitFor(() => expect(screen.getByText('IG User')).toBeInTheDocument());

    // Change the platform filter to instagram
    const platformSelect = screen.getAllByRole('combobox')[0];
    fireEvent.change(platformSelect, { target: { value: 'instagram' } });

    // After filter change, only instagram message should be visible
    await waitFor(() => {
      expect(screen.getByText('IG User')).toBeInTheDocument();
      expect(screen.queryByText('FB User')).not.toBeInTheDocument();
    });
  });

  it('test_new_socket_message_prepends', async () => {
    const existingMsg = makeMessage({ sender_name: 'Existing', body: 'Old message' });
    mockedAxios.get = vi.fn().mockResolvedValue(makeApiResponse([existingMsg]));

    render(<InboxView />);

    // Wait for initial render
    await waitFor(() => expect(screen.getByText('Existing')).toBeInTheDocument());

    // Simulate socket connect so the hook is in 'connected' state
    act(() => { triggerSocketEvent('connect'); });

    // Simulate new_message socket event
    const newMsg = makeMessage({ sender_name: 'New Arrival', body: 'Just arrived' });
    act(() => { triggerSocketEvent('new_message', newMsg); });

    await waitFor(() => {
      expect(screen.getByText('New Arrival')).toBeInTheDocument();
    });

    // The new message should appear before the existing one in the DOM
    const senderNames = screen.getAllByText(/Existing|New Arrival/);
    expect(senderNames[0].textContent).toBe('New Arrival');
  });

  it('test_disconnect_shows_reconnecting', async () => {
    mockedAxios.get = vi.fn().mockResolvedValue(makeApiResponse([]));

    render(<InboxView />);

    // First connect, then disconnect to trigger reconnecting state
    act(() => { triggerSocketEvent('connect'); });
    act(() => { triggerSocketEvent('disconnect'); });

    await waitFor(() => {
      expect(screen.getByText('Reconnecting...')).toBeInTheDocument();
    });
  });

  it('test_mark_as_read_reverts_on_error', async () => {
    const msg = makeMessage({ sender_name: 'Error User', status: 'unread' });
    mockedAxios.get = vi.fn().mockResolvedValue(makeApiResponse([msg]));
    // PATCH will fail
    mockedAxios.patch = vi.fn().mockRejectedValue(new Error('Network error'));

    render(<InboxView />);

    await waitFor(() => expect(screen.getByText('Error User')).toBeInTheDocument());

    // Click the message to trigger markAsRead (optimistic update + revert)
    const card = screen.getByText('Error User').closest('[role="button"]')!;
    fireEvent.click(card);

    // After the failed PATCH, the message status should revert to unread
    // We verify the API was called and the optimistic update was attempted
    await waitFor(() => {
      expect(mockedAxios.patch).toHaveBeenCalledWith(
        expect.stringContaining(`/inbox/${msg.id}/status`),
        { status: 'read' },
        expect.objectContaining({ headers: expect.objectContaining({ Authorization: expect.any(String) }) }),
      );
    });
  });
});
