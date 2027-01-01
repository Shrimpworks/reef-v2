// A deliberately simple order book, to work out what the venue should have answered. It follows the
// same rules as the Go model in services/matching-engine/internal/app/model_test.go, self-trades aside.
export class Book {
  orders = new Map()
  trades = []
  #turn = 0

  resting(side) {
    return [...this.orders.values()].filter((o) => o.side === side && !o.cancelled && o.remaining > 0)
  }

  #match(incoming) {
    const buying = incoming.side === 'BUY'
    const reachable = this.resting(buying ? 'SELL' : 'BUY')
      .filter((o) => (buying ? o.price <= incoming.price : o.price >= incoming.price))
      .sort((a, b) => (buying ? a.price - b.price : b.price - a.price) || a.turn - b.turn)
    for (const o of reachable) {
      if (incoming.remaining === 0) break
      const quantity = Math.min(incoming.remaining, o.remaining)
      incoming.remaining -= quantity
      o.remaining -= quantity
      const [buy, sell] = buying ? [incoming, o] : [o, incoming]
      this.trades.push({ buy: buy.id, sell: sell.id, quantity, price: o.price })
    }
  }

  // Each of these returns '' when the command is accepted, or the reason it is refused.
  submit({ id, side, quantity, price, timeInForce }) {
    if (this.orders.has(id)) return 'DUPLICATE_ORDER_ID'
    const order = { id, side, quantity, price, remaining: quantity, cancelled: false, turn: ++this.#turn }
    this.#match(order)
    this.orders.set(id, order)
    if (timeInForce === 'IOC' && order.remaining > 0) Object.assign(order, { remaining: 0, cancelled: true })
    return ''
  }

  #refusal(order) {
    if (!order) return 'NOT_FOUND'
    return order.cancelled || order.remaining === 0 ? 'INVALID_STATE' : ''
  }

  cancel({ id }) {
    const order = this.orders.get(id)
    const refusal = this.#refusal(order)
    if (!refusal) Object.assign(order, { remaining: 0, cancelled: true })
    return refusal
  }

  modify({ id, quantity, price }) {
    const order = this.orders.get(id)
    const refusal = this.#refusal(order)
    if (refusal) return refusal
    const filled = order.quantity - order.remaining
    if (quantity <= filled) return 'VALIDATION_ERROR'
    // A new price or a larger size goes to the back of the queue.
    const requeue = price !== order.price || quantity > order.quantity
    Object.assign(order, { quantity, price, remaining: quantity - filled })
    if (requeue) {
      order.turn = ++this.#turn
      this.#match(order)
    }
    return ''
  }

  // What a member sees when they look their order up. Its size is left out: the venue shows the size
  // as first sent, even after a change, next to the current price and what is left.
  view({ id, side, quantity, price, remaining, cancelled }) {
    const status = cancelled ? 'CANCELLED' : remaining === 0 ? 'FILLED' : remaining < quantity ? 'PARTIALLY_FILLED' : 'OPEN'
    return { id, side, price, remaining, status }
  }

  // Quantity waiting at each price, best first.
  levels(side) {
    const levels = new Map()
    for (const o of this.resting(side)) levels.set(o.price, (levels.get(o.price) ?? 0) + o.remaining)
    return [...levels].sort(([a], [b]) => (side === 'BUY' ? b - a : a - b))
  }
}
