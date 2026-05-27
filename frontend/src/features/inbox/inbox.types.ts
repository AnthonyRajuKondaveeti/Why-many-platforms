export interface InboxMessage {
  id: string;
  platform: 'instagram' | 'facebook' | 'linkedin' | 'x' | 'youtube' | 'telegram';
  platform_message_id: string;
  sender_name: string | null;
  body: string | null;
  status: 'unread' | 'read' | 'snoozed';
  created_at: string; // ISO-8601
  metadata: Record<string, unknown> | null;
}

export interface InboxListResponse {
  messages: InboxMessage[];
  next_cursor: string | null;
}

export type ConnectionStatus = 'connected' | 'reconnecting' | 'disconnected';

// No token or credential fields — privacy requirement
