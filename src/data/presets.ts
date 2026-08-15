export interface MessagePreset {
  id: string
  label: string
  key: string
  headers: Record<string, string>
  payload: Record<string, unknown>
}

export const MESSAGE_PRESETS: MessagePreset[] = [
  {
    id: 'order-ana',
    label: 'Pedido da Ana (key: customer-ana)',
    key: 'customer-ana',
    headers: { 'event-type': 'order.created', tenant: 'acme' },
    payload: { id: 'ORD-9821', customer: 'Ana Clara', total: 189.9 },
  },
  {
    id: 'payment-bruno',
    label: 'Pagamento do Bruno (key: customer-bruno)',
    key: 'customer-bruno',
    headers: { 'event-type': 'payment.paid', tenant: 'acme' },
    payload: { id: 'PAY-4410', customer: 'Bruno Lima', amount: 189.9 },
  },
  {
    id: 'email-clara',
    label: 'E-mail da Clara (key: customer-clara)',
    key: 'customer-clara',
    headers: { 'event-type': 'email.send', tenant: 'globex' },
    payload: { to: 'clara@example.com', template: 'order-confirmed' },
  },
  {
    id: 'order-ana-2',
    label: 'Segundo pedido da Ana (mesma key)',
    key: 'customer-ana',
    headers: { 'event-type': 'order.created', tenant: 'acme' },
    payload: { id: 'ORD-9822', customer: 'Ana Clara', total: 42.5 },
  },
  {
    id: 'no-key',
    label: 'Sem key (round-robin entre partitions)',
    key: '',
    headers: { 'event-type': 'order.created', tenant: 'acme' },
    payload: { id: 'ORD-ANON', note: 'sem key → distribuição cíclica' },
  },
]
